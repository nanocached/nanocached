using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Text;
using Xunit;

namespace Nanocached.Tests;

[Collection(DialSettings.CollectionName)]
public sealed class NodeLeftListInFlightTests : IDisposable
{
    private const string Listed = "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6";
    private const string Added = "a9e1c3d5-2f4b-4a6c-8e0d-1b3c5d7e9f20";

    private readonly List<IDisposable> _disposables = new();

    public void Dispose()
    {
        for (int i = _disposables.Count - 1; i >= 0; i--) _disposables[i].Dispose();
    }

    private T Own<T>(T disposable) where T : IDisposable
    {
        _disposables.Add(disposable);
        return disposable;
    }

    private sealed class DepartingNode : IDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly int _heldFrames;
        private readonly string _answer;
        private readonly TaskCompletionSource _answerWrongNode =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _closedByTheClient =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _getFrames;
        private int _incrFrames;

        public DepartingNode(int heldFrames, string answer = "W\n")
        {
            _heldFrames = heldFrames;
            _answer = answer;
            _listener.Start();
            _ = ServeFirstConnectionAsync();
        }

        public string Address => $"127.0.0.1:{((IPEndPoint)_listener.LocalEndpoint).Port}";

        public int GetFrames => Volatile.Read(ref _getFrames);

        public int IncrFrames => Volatile.Read(ref _incrFrames);

        public Task ClosedByTheClient => _closedByTheClient.Task;

        public void AnswerWrongNode() => _answerWrongNode.TrySetResult();

        public async Task<bool> StillOpenAsync() =>
            await Task.WhenAny(ClosedByTheClient, Task.Delay(100)) != ClosedByTheClient;

        public void Dispose()
        {
            _answerWrongNode.TrySetResult();
            _listener.Stop();
        }

        private async Task ServeFirstConnectionAsync()
        {
            try
            {
                using TcpClient client = await _listener.AcceptTcpClientAsync();
                NetworkStream stream = client.GetStream();
                try
                {
                    string[] auth = (await Wire.ReadLineAsync(stream)).Split(' ');
                    await Wire.ReadExactlyAsync(stream, int.Parse(auth[1]));
                    await Wire.WriteAsync(stream, "On\n");
                    for (int held = 0; held < _heldFrames; held++) await ReadFrameAsync(stream);
                    _ = AnswerHeldFramesAsync(stream);
                    await ReadFrameAsync(stream);
                }
                catch (Exception error) when (error is IOException or EndOfStreamException or ObjectDisposedException)
                {
                }
                _closedByTheClient.TrySetResult();
            }
            catch (Exception error) when (error is SocketException or ObjectDisposedException)
            {
            }
        }

        private async Task AnswerHeldFramesAsync(NetworkStream stream)
        {
            await _answerWrongNode.Task;
            try
            {
                for (int held = 0; held < _heldFrames; held++) await Wire.WriteAsync(stream, _answer);
            }
            catch (Exception error) when (error is IOException or ObjectDisposedException)
            {
            }
        }

        private async Task ReadFrameAsync(NetworkStream stream)
        {
            string[] parts = (await Wire.ReadLineAsync(stream)).Split(' ');
            switch (parts[0])
            {
                case "G":
                    await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]));
                    Interlocked.Increment(ref _getFrames);
                    break;
                case "i":
                    await Wire.ReadExactlyAsync(stream, int.Parse(parts[1]) + int.Parse(parts[2]));
                    Interlocked.Increment(ref _incrFrames);
                    break;
                default:
                    throw new IOException("unexpected frame " + parts[0]);
            }
        }
    }

    private sealed record Leaving(
        NanocachedClient Client, DepartingNode Departing, MockNode Successor, MockDiscovery Discovery)
    {
        public async Task RefreshOntoTheSuccessorAsync()
        {
            Discovery.SetNodes(new[] { (Added, Successor.Address) });
            await (Task)typeof(NanocachedClient)
                .GetMethod("MaybeRefreshAsync", BindingFlags.NonPublic | BindingFlags.Instance)!
                .Invoke(Client, new object?[] { true })!;
        }
    }

    private Task<Leaving> ClusterWhoseOnlyNodeLeavesAsync(int heldFrames) =>
        ClusterWhoseOnlyNodeIsAsync(new DepartingNode(heldFrames));

    private async Task<Leaving> ClusterWhoseOnlyNodeIsAsync(DepartingNode node)
    {
        DepartingNode departing = Own(node);
        MockNode successor = Own(new MockNode());
        MockDiscovery discovery = Own(new MockDiscovery(new[] { (Listed, departing.Address) }));
        NanocachedClient client = await NanocachedClient.ConnectAsync(
            new NanocachedClient.Options { Addresses = { ("127.0.0.1", discovery.Port) } });
        _disposables.Add(new CloseOnce(client));
        await Task.Delay(250);
        successor.Store[MockNode.KeyOf(Encoding.UTF8.GetBytes("ctr"))] = Encoding.UTF8.GetBytes("41");
        return new Leaving(client, departing, successor, discovery);
    }

    private sealed class CloseOnce : IDisposable
    {
        private readonly NanocachedClient _client;

        public CloseOnce(NanocachedClient client) => _client = client;

        public void Dispose()
        {
            if (!_client.IsClosed) _client.Close();
        }
    }

    private static async Task WaitForAsync(Func<bool> condition, string what)
    {
        DateTime deadline = DateTime.UtcNow.AddSeconds(5);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("timed out waiting for " + what);
            await Task.Delay(5);
        }
    }

    private static Task<T> Within5Seconds<T>(Task<T> task) => task.WaitAsync(TimeSpan.FromSeconds(5));

    private static Task Within5Seconds(Task task) => task.WaitAsync(TimeSpan.FromSeconds(5));

    [Fact]
    public async Task AnIncrInFlightWhenItsNodeLeavesTheListReadsTheWAndRunsOnTheNewOwner()
    {
        Leaving cluster = await ClusterWhoseOnlyNodeLeavesAsync(1);

        Task<long?> incr = cluster.Client.IncrAsync("ctr", 1);
        await WaitForAsync(() => cluster.Departing.IncrFrames == 1, "the incr to reach the departing node");
        await cluster.RefreshOntoTheSuccessorAsync();
        Assert.True(
            await cluster.Departing.StillOpenAsync(),
            "the refresh closed the connection while the incr was waiting for its reply");
        cluster.Departing.AnswerWrongNode();

        Assert.Equal(42, await Within5Seconds(incr));
        Assert.Equal(1, cluster.Departing.IncrFrames);
        Assert.Equal(1, cluster.Successor.IncrRequestCount);
        await Within5Seconds(cluster.Departing.ClosedByTheClient);
    }

    [Fact]
    public async Task AGetAheadOfAnIncrOnANodeThatLeftIsReroutedAtOnceAndTheIncrStillReadsItsW()
    {
        Leaving cluster = await ClusterWhoseOnlyNodeLeavesAsync(2);

        Task<string?> get = cluster.Client.GetAsync("other");
        await WaitForAsync(() => cluster.Departing.GetFrames == 1, "the get to reach the departing node");
        Task<long?> incr = cluster.Client.IncrAsync("ctr", 1);
        await WaitForAsync(() => cluster.Departing.IncrFrames == 1, "the incr to reach the departing node");
        await cluster.RefreshOntoTheSuccessorAsync();

        Assert.Null(await Within5Seconds(get));
        Assert.False(incr.IsCompleted, "the incr returned before the departing node answered");
        cluster.Departing.AnswerWrongNode();

        Assert.Equal(42, await Within5Seconds(incr));
        Assert.Equal(1, cluster.Successor.IncrRequestCount);
        await Within5Seconds(cluster.Departing.ClosedByTheClient);
    }

    [Fact]
    public async Task ARefreshClosesTheConnectionOfANodeThatLeftWhenOnlyRepeatableRequestsWait()
    {
        Leaving cluster = await ClusterWhoseOnlyNodeLeavesAsync(1);

        Task<string?> get = cluster.Client.GetAsync("other");
        await WaitForAsync(() => cluster.Departing.GetFrames == 1, "the get to reach the departing node");
        await cluster.RefreshOntoTheSuccessorAsync();

        await Within5Seconds(cluster.Departing.ClosedByTheClient);
        Assert.Null(await Within5Seconds(get));
    }

    [Fact]
    public async Task CloseEndsAnIncrStillWaitingOnANodeThatLeft()
    {
        Leaving cluster = await ClusterWhoseOnlyNodeLeavesAsync(1);

        Task<long?> incr = cluster.Client.IncrAsync("ctr", 1);
        await WaitForAsync(() => cluster.Departing.IncrFrames == 1, "the incr to reach the departing node");
        await cluster.RefreshOntoTheSuccessorAsync();
        Assert.False(incr.IsCompleted, "the refresh ended the incr before the departing node answered");
        cluster.Client.Close();

        ConnectionLostException lost =
            await Assert.ThrowsAsync<ConnectionLostException>(() => Within5Seconds(incr));
        Assert.False(lost.RequestNotSent);
        Assert.False(lost.TimedOut);
        Assert.Equal(0, cluster.Successor.IncrRequestCount);
        await Within5Seconds(cluster.Departing.ClosedByTheClient);
    }

    [Fact]
    public async Task AnIncrOnANodeThatLeftAndNeverAnswersEndsAtTheRequestTimeout()
    {
        TimeSpan defaultTimeout = Connection.RequestTimeout;
        Connection.RequestTimeout = TimeSpan.FromMilliseconds(300);
        try
        {
            Leaving cluster = await ClusterWhoseOnlyNodeLeavesAsync(1);

            Task<long?> incr = cluster.Client.IncrAsync("ctr", 1);
            await WaitForAsync(() => cluster.Departing.IncrFrames == 1, "the incr to reach the departing node");
            await cluster.RefreshOntoTheSuccessorAsync();

            ConnectionLostException lost =
                await Assert.ThrowsAsync<ConnectionLostException>(() => Within5Seconds(incr));
            Assert.True(lost.TimedOut, $"want the request timeout, got: {lost.Message}");
            Assert.Equal(0, cluster.Successor.IncrRequestCount);
            await Within5Seconds(cluster.Departing.ClosedByTheClient);
        }
        finally
        {
            Connection.RequestTimeout = defaultTimeout;
        }
    }

    [Fact]
    public async Task AnIncrThatANodeThatLeftAnswersWithAResultStaysOutcomeUnknown()
    {
        Leaving cluster = await ClusterWhoseOnlyNodeIsAsync(new DepartingNode(1, "I 2\n42"));

        Task<long?> incr = cluster.Client.IncrAsync("ctr", 1);
        await WaitForAsync(() => cluster.Departing.IncrFrames == 1, "the incr to reach the departing node");
        await cluster.RefreshOntoTheSuccessorAsync();
        cluster.Departing.AnswerWrongNode();

        ConnectionLostException lost =
            await Assert.ThrowsAsync<ConnectionLostException>(() => Within5Seconds(incr));
        Assert.False(lost.RequestNotSent);
        Assert.False(lost.TimedOut);
        Assert.Equal(0, cluster.Successor.IncrRequestCount);
        await Within5Seconds(cluster.Departing.ClosedByTheClient);
    }

    [Fact]
    public async Task ARefreshDoesNotKeepTheConnectionOfANodeThatLeftOpenForAReadRepair()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        try
        {
            using var near = new TcpClient();
            await near.ConnectAsync(IPAddress.Loopback, ((IPEndPoint)listener.LocalEndpoint).Port);
            using TcpClient far = await listener.AcceptTcpClientAsync();
            var connection = new Connection(near.GetStream());

            Task<bool> repair = connection.ReadRepairAsync(
                Array.Empty<byte>(), Encoding.UTF8.GetBytes("k"), Encoding.UTF8.GetBytes("v"), 60);
            Assert.StartsWith("k ", await Within5Seconds(Wire.ReadLineAsync(far.GetStream())));
            connection.CloseAfterUnrepeatableReplies();

            await Assert.ThrowsAsync<ConnectionLostException>(() => Within5Seconds(repair));
            Assert.True(connection.IsClosed, "the connection stayed open for the repair");
        }
        finally
        {
            listener.Stop();
        }
    }
}
