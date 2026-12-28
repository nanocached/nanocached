using System.Net;
using System.Net.Sockets;
using Xunit;

namespace Nanocached.Tests;

[Collection(DialSettings.CollectionName)]
public class ClosedProxyFailoverTests
{
    private sealed class ProxyHoldingItsHandshake : IDisposable
    {
        private static readonly byte[] SecretRefused = "En\n"u8.ToArray();

        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly object _lock = new();
        private readonly List<Socket> _held = new();
        private bool _answering;
        private int _dials;

        public ProxyHoldingItsHandshake()
        {
            _listener.Start();
            _ = AcceptLoopAsync();
        }

        public string Address => $"127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";

        public bool Dialed => Volatile.Read(ref _dials) > 0;

        public void RefuseTheSecretOfEveryDial()
        {
            List<Socket> held;
            lock (_lock)
            {
                _answering = true;
                held = _held.ToList();
                _held.Clear();
            }
            foreach (Socket socket in held) Refuse(socket);
        }

        public void Dispose()
        {
            _listener.Stop();
            lock (_lock)
            {
                foreach (Socket socket in _held) socket.Dispose();
                _held.Clear();
            }
        }

        private async Task AcceptLoopAsync()
        {
            while (true)
            {
                Socket socket;
                try
                {
                    socket = await _listener.AcceptSocketAsync();
                }
                catch (Exception error) when (error is SocketException or ObjectDisposedException)
                {
                    return;
                }
                _ = DrainAsync(socket);
                bool answerNow;
                lock (_lock)
                {
                    answerNow = _answering;
                    if (!answerNow) _held.Add(socket);
                }
                Interlocked.Increment(ref _dials);
                if (answerNow) Refuse(socket);
            }
        }

        private static async Task DrainAsync(Socket socket)
        {
            var buffer = new byte[256];
            try
            {
                while (await socket.ReceiveAsync(buffer) > 0)
                {
                }
            }
            catch (Exception error) when (error is SocketException or ObjectDisposedException)
            {
            }
            socket.Dispose();
        }

        private static void Refuse(Socket socket)
        {
            try
            {
                socket.Send(SecretRefused);
                socket.Shutdown(SocketShutdown.Send);
            }
            catch (Exception error) when (error is SocketException or ObjectDisposedException)
            {
            }
        }
    }

    private static async Task WaitForAsync(Func<bool> condition, string what)
    {
        for (int i = 0; i < 2000; i++)
        {
            if (condition()) return;
            await Task.Delay(5);
        }
        Assert.Fail("timed out waiting for " + what);
    }

    [Theory]
    [InlineData(3)]
    [InlineData(1)]
    public async Task AFailoverEndsAsClosedWithoutDialingAFurtherProxyOnceTheClientIsClosed(int otherProxies)
    {
        var pinned = new MockNode();
        using var discovery = new MockDiscovery(Array.Empty<(string, string)>());
        discovery.SetProxies(new[] { ("pinned", pinned.Address) });
        var options = new NanocachedClient.Options { ViaProxy = true };
        options.Addresses.Add(("127.0.0.1", discovery.Port));
        NanocachedClient client = await NanocachedClient.ConnectAsync(options);
        var others = Enumerable.Range(0, otherProxies).Select(_ => new ProxyHoldingItsHandshake()).ToList();
        try
        {
            discovery.SetProxies(others.Select((proxy, i) => ($"other-{i}", proxy.Address)).ToList());
            pinned.Dispose();

            Task<string?> get = client.GetAsync("k");
            await WaitForAsync(() => others.Any(proxy => proxy.Dialed), "the failover's first dial");
            client.Close();
            foreach (ProxyHoldingItsHandshake proxy in others) proxy.RefuseTheSecretOfEveryDial();

            Exception? error = await Record.ExceptionAsync(() => get.WaitAsync(TimeSpan.FromSeconds(20)));
            Assert.Multiple(
                () => Assert.IsType<AlreadyClosedException>(error),
                () => Assert.Equal(1, others.Count(proxy => proxy.Dialed)));
        }
        finally
        {
            client.Close();
            foreach (ProxyHoldingItsHandshake proxy in others) proxy.Dispose();
        }
    }
}
