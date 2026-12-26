using System.Net;
using System.Net.Sockets;
using System.Text;
using Xunit;

namespace Nanocached.Tests;

[Collection(DialSettings.CollectionName)]
public class SetManyFailureCauseTests
{
    private const string Primary = "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6";
    private const string Replica = "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47";

    private static string KeyWithPrimary(string name)
    {
        var ring = new HashRing(new[] { Primary, Replica });
        for (int i = 0; ; i++)
        {
            string key = $"key-{i}";
            if (ring.Owners(Encoding.UTF8.GetBytes(key), 2)[0] == name) return key;
        }
    }

    private static MockDiscovery Listing(string first, string second, int replication = 2) =>
        new(new[] { (Primary, first), (Replica, second) }, replication);

    private static NanocachedClient.Options Seed(MockDiscovery discovery, string? secret = null) => new()
    {
        Addresses = { ("127.0.0.1", discovery.Port) },
        AuthSecret = secret,
    };

    [Fact]
    public async Task SetManyReportsWhyThePrimaryWasLostNotAReplica()
    {
        using var primary = new MockNode();
        using var replica = new LateHangUpListener();
        using MockDiscovery discovery = Listing(primary.Address, replica.Address);
        NanocachedClient.Options options = Seed(discovery);
        options.DisableReconnectCooldown = true;
        using NanocachedClient client = await NanocachedClient.ConnectAsync(options);
        primary.FailMultiSetFromRequestOnward(1);

        var error = await Assert.ThrowsAsync<PartialConnectionLostException<HashSet<string>>>(
            () => client.SetManyAsync(new Dictionary<string, string> { [KeyWithPrimary(Primary)] = "v" }));

        Assert.Contains("could not reach the primary of 1 of 1 keys", error.Message);
        Assert.DoesNotContain(replica.Address, error.Message);
    }

    private sealed class LateHangUpListener : IDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);

        public LateHangUpListener()
        {
            _listener.Start();
            _ = AcceptLoopAsync();
        }

        public string Address => $"127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";

        public void Dispose() => _listener.Stop();

        private async Task AcceptLoopAsync()
        {
            try
            {
                while (true) _ = HangUpLateAsync(await _listener.AcceptTcpClientAsync());
            }
            catch (Exception error) when (error is SocketException or ObjectDisposedException)
            {
                return;
            }
        }

        private static async Task HangUpLateAsync(TcpClient accepted)
        {
            await Task.Delay(100);
            accepted.Dispose();
        }
    }
}
