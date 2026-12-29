using System.Reflection;
using System.Text;
using Xunit;

namespace Nanocached.Tests;

[Collection(DialSettings.CollectionName)]
public sealed class OwnerTrackingTests : IDisposable
{
    private static readonly string[] Names =
    {
        "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6",
        "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47",
    };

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

    private static async Task WaitForAsync(Func<bool> condition, string what)
    {
        DateTime deadline = DateTime.UtcNow.AddSeconds(5);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("timed out waiting for " + what);
            await Task.Delay(5);
        }
    }

    private static object? Invoke(NanocachedClient client, string method, params object?[] arguments) =>
        typeof(NanocachedClient).GetMethod(method, BindingFlags.NonPublic | BindingFlags.Instance)!
            .Invoke(client, arguments);

    private static Task RefreshAsync(NanocachedClient client) => (Task)Invoke(client, "MaybeRefreshAsync", true)!;

    private static IReadOnlyList<string> OwnersNow(NanocachedClient client, string key) =>
        (IReadOnlyList<string>)Invoke(client, "OwnerNames", Array.Empty<byte>(), Encoding.UTF8.GetBytes(key))!;

    private static string StoreKey(string key) => MockNode.KeyOf(Encoding.UTF8.GetBytes(key));

    private static string? ValueOn(MockNode node, string key) =>
        node.Store.TryGetValue(StoreKey(key), out byte[]? value) ? Encoding.UTF8.GetString(value) : null;

    private static void Store(MockNode node, string key, string value) =>
        node.Store[StoreKey(key)] = Encoding.UTF8.GetBytes(value);

    private async Task<NanocachedClient> ConnectAsync(MockDiscovery discovery, Action<NanocachedClient.Options>? configure = null)
    {
        var options = new NanocachedClient.Options { Addresses = { ("127.0.0.1", discovery.Port) } };
        configure?.Invoke(options);
        NanocachedClient client = Own(await NanocachedClient.ConnectAsync(options));
        await Task.Delay(250);
        return client;
    }

    private static List<string> KeysThatMoveToTheAddedNode(int count)
    {
        var before = new HashRing(Names);
        var after = new HashRing(new[] { Names[0], Added });
        return Enumerable.Range(0, 1000).Select(i => "k" + i)
            .Where(key => before.Owners(Encoding.UTF8.GetBytes(key), 2)[0] == Names[0]
                && after.Owners(Encoding.UTF8.GetBytes(key), 2)[0] == Added)
            .Take(count).ToList();
    }

    private sealed record DetachedFollowUp(
        NanocachedClient Client, MockDiscovery Discovery, MockNode Primary, MockNode Refusing, MockNode Added,
        List<string> Keys)
    {
        public async Task RefuseWhileARefreshRunsAsync(Func<Task> write)
        {
            Discovery.LaterListDelayMillis = 200;
            Refusing.AnswerWrongNodeOnSetOnce();
            int fetches = Discovery.ConnectionCount;
            await Client.SetAsync(Keys[2], "opens the refresh");
            await WaitForAsync(() => Discovery.ConnectionCount == fetches + 1, "the first refresh to start");
            for (int i = 0; i < 100; i++) Refusing.AnswerWrongNodeOnce();
            await write();
            await WaitForAsync(
                () => OwnersNow(Client, Keys[0])[0] == OwnerTrackingTests.Added, "the first refresh to install the new list");
        }
    }

    private async Task<DetachedFollowUp> StartDetachedFollowUpAsync()
    {
        MockNode primary = Own(new MockNode());
        MockNode refusing = Own(new MockNode());
        MockNode added = Own(new MockNode());
        MockDiscovery discovery = Own(new MockDiscovery(
            new List<(string, string)> { (Names[0], primary.Address), (Names[1], refusing.Address) }, 2));
        NanocachedClient client = await ConnectAsync(discovery, options => options.FireAndForgetReplicas = true);
        discovery.SetNodes(new List<(string, string)> { (Names[0], primary.Address), (Added, added.Address) });
        return new DetachedFollowUp(client, discovery, primary, refusing, added, KeysThatMoveToTheAddedNode(3));
    }

    private static readonly Dictionary<string, Func<NanocachedClient, string, string, Task>> Writes = new()
    {
        ["set"] = (client, key, value) => client.SetAsync(key, value),
        ["set bytes"] = (client, key, value) =>
            client.SetAsync(Encoding.UTF8.GetBytes(key), Encoding.UTF8.GetBytes(value)),
        ["set many"] = (client, key, value) => client.SetManyAsync(new Dictionary<string, string> { [key] = value }),
        ["delete"] = (client, key, _) => client.DeleteAsync(key),
        ["expiring touch"] = (client, key, _) => client.TouchAsync(key, 0),
        ["expiring get and touch"] = (client, key, _) => client.GetAndTouchAsync(key, 0),
        ["expiring touch many"] = (client, key, _) => client.TouchManyAsync(new[] { key }, 0),
        ["put if absent"] = (client, key, value) => client.PutIfAbsentAsync(key, value),
        ["increment by 1"] = (client, key, _) => client.IncrAsync(key, 1),
        ["increment by 5"] = (client, key, _) => client.IncrAsync(key, 5),
        ["delete if matches"] = async (client, key, _) =>
        {
            await client.SetAsync(key, "new");
            (string Value, string Token)? current = await client.GetWithTokenAsync(key);
            Assert.True(await client.DeleteIfMatchesAsync(key, current!.Value.Token));
        },
        ["clear"] = (client, _, _) => client.Namespace("").ClearAsync(),
        ["clear all"] = (client, _, _) => client.ClearAllAsync(),
    };

    [Theory]
    [InlineData("set", "set", null, "new")]
    [InlineData("set", "set bytes", null, "new")]
    [InlineData("set", "set many", null, "new")]
    [InlineData("set", "delete", null, null)]
    [InlineData("set", "expiring touch", null, null)]
    [InlineData("set", "expiring get and touch", null, null)]
    [InlineData("set", "expiring touch many", null, null)]
    [InlineData("set", "clear", null, null)]
    [InlineData("set", "clear all", null, null)]
    [InlineData("delete", "set", "old", "new")]
    [InlineData("expiring touch", "set", "old", "new")]
    [InlineData("expiring touch many", "set", "old", "new")]
    [InlineData("set many", "set", null, "new")]
    [InlineData("put if absent", "delete if matches", null, null)]
    [InlineData("increment by 1", "increment by 5", "5", "10")]
    public async Task ADetachedFollowUpLeavesOutAKeyALaterCallHasWritten(
        string earlier, string later, string? stored, string? expected)
    {
        DetachedFollowUp f = await StartDetachedFollowUpAsync();
        (string key, string untouched) = (f.Keys[0], f.Keys[1]);
        if (stored is not null)
        {
            foreach (MockNode node in new[] { f.Primary, f.Refusing, f.Added }) Store(node, key, stored);
        }
        await f.RefuseWhileARefreshRunsAsync(async () =>
        {
            await Writes[earlier](f.Client, key, "old");
            await f.Client.SetAsync(untouched, "kept");
        });

        await Writes[later](f.Client, key, "new");

        if (!later.StartsWith("clear", StringComparison.Ordinal))
        {
            await WaitForAsync(() => ValueOn(f.Added, untouched) == "kept", "the follow-up of the key written once");
        }
        await WaitForBackgroundWritesAsync(f.Client);
        Assert.Equal(expected, ValueOn(f.Added, key));
        Assert.Equal(0, f.Client.TrackedWriteKeys);
    }

    private static Task WaitForBackgroundWritesAsync(NanocachedClient client)
    {
        var permits = (SemaphoreSlim)typeof(NanocachedClient)
            .GetField("_backgroundReplicaPermits", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(client)!;
        int count = (int)typeof(NanocachedClient)
            .GetField("_backgroundReplicaPermitCount", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(client)!;
        return WaitForAsync(() => permits.CurrentCount == count, "the background replica writes");
    }

    [Fact]
    public async Task ADetachedFollowUpOfABatchLeavesOutOnlyTheKeysWrittenSince()
    {
        DetachedFollowUp f = await StartDetachedFollowUpAsync();
        (string rewritten, string untouched) = (f.Keys[0], f.Keys[1]);
        await f.RefuseWhileARefreshRunsAsync(() => f.Client.SetManyAsync(
            new Dictionary<string, string> { [rewritten] = "old", [untouched] = "kept" }));

        await f.Client.SetAsync(rewritten, "new");

        await WaitForAsync(() => ValueOn(f.Added, untouched) == "kept", "the follow-up of the key written once");
        await WaitForBackgroundWritesAsync(f.Client);
        Assert.Equal("new", ValueOn(f.Added, rewritten));
    }

    [Fact]
    public async Task ALaterTouchThatKeepsTheKeyDoesNotStopTheFollowUp()
    {
        DetachedFollowUp f = await StartDetachedFollowUpAsync();
        await f.RefuseWhileARefreshRunsAsync(() => f.Client.SetAsync(f.Keys[0], "v"));

        await f.Client.TouchAsync(f.Keys[0], 60);

        await WaitForAsync(() => ValueOn(f.Added, f.Keys[0]) == "v", "the follow-up");
    }

    [Fact]
    public async Task ACancelledWriteIsTrackedUntilItsAbandonedOperationEnds()
    {
        DetachedFollowUp f = await StartDetachedFollowUpAsync();
        f.Primary.DelaySets(300);
        using var cancel = new CancellationTokenSource();
        Task write = f.Client.SetAsync(f.Keys[0], "v", cancellationToken: cancel.Token);
        await WaitForAsync(() => f.Primary.SetRequestCount == 1, "the set to reach the primary");

        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => write);

        Assert.Equal(1, f.Client.TrackedWriteKeys);
        await WaitForAsync(() => f.Client.TrackedWriteKeys == 0, "the abandoned write to end");
    }

    [Theory]
    [InlineData("write", "held", true, "dropped")]
    [InlineData("write", "held", false, "sent")]
    [InlineData("write that began before the earlier one was answered", "sent", true, "sent")]
    [InlineData("touch that keeps the key", "sent", true, "sent")]
    [InlineData("write of another key", "sent", true, "sent")]
    [InlineData("write of the key in another namespace", "sent", true, "sent")]
    [InlineData("clear", "held", true, "dropped")]
    [InlineData("clear all", "held", true, "dropped")]
    [InlineData("clear of another namespace", "sent", true, "sent")]
    public async Task AFollowUpIsHeldOrDroppedByWhatLaterCallsDid(
        string laterCall, string whileItRuns, bool wrote, string onceAnswered)
    {
        byte[] none = Array.Empty<byte>();
        byte[] other = Encoding.UTF8.GetBytes("other");
        static byte[][] Keys() => new[] { Encoding.UTF8.GetBytes(Key) };
        var order = new WriteOrder();
        WriteOrder.WriteCall earlier = order.Begin(none, Keys(), writes: true);
        bool overlaps = laterCall.StartsWith("write that began before", StringComparison.Ordinal);
        if (!overlaps) earlier.Settle(wrote: true);
        WriteOrder.WriteCall later = laterCall switch
        {
            "clear" => order.BeginClear(none),
            "clear all" => order.BeginClear(null),
            "clear of another namespace" => order.BeginClear(other),
            "write of another key" => order.Begin(none, new[] { other }, writes: true),
            "write of the key in another namespace" => order.Begin(other, Keys(), writes: true),
            "touch that keeps the key" => order.Begin(none, Keys(), writes: false),
            _ => order.Begin(none, Keys(), writes: true),
        };
        if (overlaps) earlier.Settle(wrote: true);
        (string State, Task Wait) FollowUp()
        {
            (List<int> ready, List<int> blocked, Task wait) = earlier.SortFollowUp(none, Keys(), new[] { 0 });
            Assert.Equal(ready.Count == 1, earlier.Admits("a", none, Keys()));
            return (ready.Count == 1 ? "sent" : blocked.Count == 1 ? "held" : "dropped", wait);
        }

        (string state, Task wait) = FollowUp();
        Assert.Equal(whileItRuns, state);
        Assert.Equal(whileItRuns != "held", wait.IsCompleted);

        later.Settle(wrote);
        await wait.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(onceAnswered, FollowUp().State);

        later.Dispose();
        earlier.Dispose();
        Assert.Equal(0, order.TrackedKeys);
    }

    [Fact]
    public void ABackgroundLegThatEndsFirstDoesNotDecideItsCall()
    {
        byte[] none = Array.Empty<byte>();
        byte[][] keys = { Encoding.UTF8.GetBytes(Key) };
        var order = new WriteOrder();
        WriteOrder.WriteCall earlier = order.Begin(none, keys, writes: true);
        earlier.Settle(wrote: true);
        WriteOrder.WriteCall later = order.Begin(none, keys, writes: true);
        later.Retain();
        later.Release();

        (List<int> ready, List<int> blocked, _) = earlier.SortFollowUp(none, keys, new[] { 0 });
        Assert.Empty(ready);
        Assert.Single(blocked);

        later.Settle(wrote: false);
        Assert.True(earlier.Admits("a", none, keys));
        later.Dispose();
        earlier.Dispose();
        Assert.Equal(0, order.TrackedKeys);
    }

    [Theory]
    [InlineData(false, "answered")]
    [InlineData(false, "never sent", "never sent")]
    [InlineData(false, "wrong node")]
    [InlineData(true, "reply lost")]
    [InlineData(true, "reply lost", "never sent")]
    public async Task ACallIsUnsureOnceAnAttemptMayHaveReachedThePrimary(bool unsure, params string[] attempts)
    {
        var call = new WriteOrder.WriteCall();
        foreach (string attempt in attempts)
        {
            Exception? failure = attempt switch
            {
                "never sent" => new ConnectionLostException(attempt, requestNotSent: true),
                "wrong node" => new WrongNodeException(),
                "reply lost" => new ConnectionLostException(attempt),
                _ => null,
            };
            Func<Connection, Task<bool>> op = NanocachedClient.RecordingAttempts(
                call, _ => failure is null ? Task.FromResult(true) : Task.FromException<bool>(failure));
            Assert.Same(failure, await Record.ExceptionAsync(() => op(null!)));
        }

        Assert.Equal(unsure, call.MayHaveWritten);
    }

    [Theory]
    [InlineData(2)]
    [InlineData(1)]
    public async Task ABatchedSetCountsAsWrittenOnlyTheKeysOfAChunkThatWasSent(int failsFrom)
    {
        MockNode node = Own(new MockNode());
        MockDiscovery discovery = Own(new MockDiscovery(new List<(string, string)> { (Names[0], node.Address) }, 1));
        NanocachedClient client = await ConnectAsync(discovery, options => options.FireAndForgetReplicas = true);
        WriteOrder writes = WritesOf(client);
        List<string> keys = Enumerable.Range(0, 1_200).Select(i => "k" + i).ToList();
        byte[][] keyBytes = keys.Select(Encoding.UTF8.GetBytes).ToArray();
        using WriteOrder.WriteCall earlier = writes.Begin(Array.Empty<byte>(), keyBytes, writes: true);
        earlier.Settle(wrote: true);
        node.FailMultiSetFromRequestOnward(failsFrom);

        await Assert.ThrowsAnyAsync<ConnectionLostException>(
            () => client.SetManyAsync(keys.ToDictionary(key => key, _ => "v")).WaitAsync(TimeSpan.FromSeconds(20)));

        Assert.False(earlier.Admits("a", Array.Empty<byte>(), new[] { keyBytes[0] }));
        Assert.True(earlier.Admits("a", Array.Empty<byte>(), new[] { keyBytes[^1] }));
    }

    [Fact]
    public async Task ARequestThatIsNotAdmittedIsNotSentAndLeavesTheConnectionOpen()
    {
        MockNode node = Own(new MockNode());
        NanocachedClient client = Own(await NanocachedClient.ConnectAsync(
            new NanocachedClient.Options { Addresses = { ("127.0.0.1", node.Port) } }));
        Connection connection = await (Task<Connection>)Invoke(client, "SlotConnectionAsync", (string?)null)!;
        byte[] key = Encoding.UTF8.GetBytes(Key);
        Task SetAsync(string value, Func<bool>? admit = null) => connection
            .SetAsync(Array.Empty<byte>(), key, Encoding.UTF8.GetBytes(value), 0, admit)
            .WaitAsync(TimeSpan.FromSeconds(5));

        await Assert.ThrowsAsync<NotAdmittedException>(() => SetAsync("old", () => false));
        await SetAsync("new");
        Assert.Equal(1, node.SetRequestCount);

        node.AnswerRetryableTimes(1);
        int asked = 0;
        await Assert.ThrowsAsync<NotAdmittedException>(() => SetAsync("old", () => ++asked == 1));
        Assert.Equal(2, asked);
        Assert.False(connection.IsClosed);
        await SetAsync("newer");
        Assert.Equal("newer", ValueOn(node, Key));
    }

    [Theory]
    [InlineData("increment of a missing key")]
    [InlineData("put if absent of a present key")]
    [InlineData("conditional delete that does not match")]
    public async Task ALaterCallThatWroteNothingDoesNotStopTheFollowUp(string later)
    {
        DetachedFollowUp f = await StartDetachedFollowUpAsync();
        string key = f.Keys[0];
        foreach (MockNode node in new[] { f.Primary, f.Refusing, f.Added }) Store(node, key, "old");
        bool deletes = later == "increment of a missing key";

        await f.RefuseWhileARefreshRunsAsync(async () =>
        {
            await Writes[deletes ? "delete" : "set"](f.Client, key, "new");
            switch (later)
            {
                case "increment of a missing key":
                    Assert.Null(await f.Client.IncrAsync(key, 1));
                    break;
                case "put if absent of a present key":
                    Assert.False(await f.Client.PutIfAbsentAsync(key, "other"));
                    break;
                default:
                    Assert.False(await f.Client.DeleteIfMatchesAsync(key, new string('0', 32)));
                    break;
            }
        });

        await WaitForAsync(
            () => ValueOn(f.Added, key) == (deletes ? null : "new"), "the earlier write to reach the added owner");
    }

    private static T Field<T>(NanocachedClient client, string name) =>
        (T)typeof(NanocachedClient).GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(client)!;

    private static WriteOrder WritesOf(NanocachedClient client) => Field<WriteOrder>(client, "_writes");

    [Theory]
    [InlineData(true, 2, true)]
    [InlineData(true, 0, true)]
    [InlineData(false, 2, false)]
    public async Task ABatchedSetRemembersALostReplyWhateverTheResendAnswers(
        bool replyLost, int wrongNodeAnswers, bool written)
    {
        MockNode node = Own(new MockNode());
        MockDiscovery discovery = Own(new MockDiscovery(new List<(string, string)> { (Names[0], node.Address) }, 1));
        NanocachedClient client = await ConnectAsync(discovery, options => options.FireAndForgetReplicas = true);
        byte[][] keys = { Encoding.UTF8.GetBytes(Key) };
        using WriteOrder.WriteCall earlier = WritesOf(client).Begin(Array.Empty<byte>(), keys, writes: true);
        earlier.Settle(wrote: true);
        if (replyLost) node.FailMultiSetOnce();
        for (int i = 0; i < wrongNodeAnswers; i++) node.AnswerWrongNodeOnce();

        Exception? error = await Record.ExceptionAsync(() => client
            .SetManyAsync(new Dictionary<string, string> { [Key] = "v" }).WaitAsync(TimeSpan.FromSeconds(5)));

        Assert.Equal(wrongNodeAnswers > 0, error is WrongNodeException);
        Assert.Equal((replyLost ? 1 : 0) + Math.Max(1, wrongNodeAnswers), node.MultiSetRequestCount);
        Assert.Equal(!written, earlier.Admits("a", Array.Empty<byte>(), keys));
    }

    private sealed record HeldFollowUp(
        NanocachedClient Client, WriteOrder.WriteCall Earlier, WriteOrder.WriteCall Later, MockNode Added, string Key)
    {
        public Task SendAsync(NanocachedClient.BackgroundSlot? slot)
        {
            byte[] key = Encoding.UTF8.GetBytes(Key);
            return Client.SendToAddedOwnersAsync(
                Array.Empty<byte>(), key, new NanocachedClient.ReplicaFanout(Earlier, Names),
                (connection, admit) => connection.SetAsync(Array.Empty<byte>(), key, new byte[] { 1 }, 0, admit), slot);
        }
    }

    private async Task<HeldFollowUp> StartAHeldFollowUpAsync()
    {
        DetachedFollowUp f = await StartDetachedFollowUpAsync();
        byte[][] keys = { Encoding.UTF8.GetBytes(f.Keys[0]) };
        WriteOrder.WriteCall earlier = Own(WritesOf(f.Client).Begin(Array.Empty<byte>(), keys, writes: true));
        earlier.Settle(wrote: true);
        WriteOrder.WriteCall later = Own(WritesOf(f.Client).Begin(Array.Empty<byte>(), keys, writes: true));
        return new HeldFollowUp(f.Client, earlier, later, f.Added, f.Keys[0]);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFollowUpThatWaitsForALaterCallGivesItsBackgroundSlotBack(bool closes)
    {
        HeldFollowUp f = await StartAHeldFollowUpAsync();
        var running = Field<SemaphoreSlim>(f.Client, "_backgroundReplicaPermits");
        var waiting = Field<SemaphoreSlim>(f.Client, "_waitingFollowUpPermits");
        (int allRunning, int allWaiting) = (running.CurrentCount, waiting.CurrentCount);
        NanocachedClient.BackgroundSlot slot = f.Client.TryTakeBackgroundSlot()!;
        async Task RunAsync()
        {
            await f.SendAsync(slot);
            slot.Free();
        }
        Task leg = RunAsync();
        await WaitForAsync(
            () => running.CurrentCount == allRunning && waiting.CurrentCount == allWaiting - 1,
            "the follow-up to wait outside the background slots");

        if (closes)
        {
            await Task.Run(f.Client.Close).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(leg.IsCompletedSuccessfully);
            Assert.False(f.Added.Store.ContainsKey(StoreKey(f.Key)));
            return;
        }
        f.Later.Settle(wrote: false);
        await leg.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(f.Added.Store.ContainsKey(StoreKey(f.Key)));
        Assert.Equal((allRunning, allWaiting), (running.CurrentCount, waiting.CurrentCount));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AnAwaitedFollowUpOrOneWithNoWaitingSlotDoesNotWaitForALaterCall(bool awaited)
    {
        HeldFollowUp f = await StartAHeldFollowUpAsync();
        var waiting = Field<SemaphoreSlim>(f.Client, "_waitingFollowUpPermits");
        int taken = awaited ? 0 : waiting.CurrentCount;
        for (int i = 0; i < taken; i++) Assert.True(waiting.Wait(0));
        NanocachedClient.BackgroundSlot? slot = awaited ? null : f.Client.TryTakeBackgroundSlot();

        await f.SendAsync(slot).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.False(f.Added.Store.ContainsKey(StoreKey(f.Key)));
        Assert.Equal(1, f.Client.Stats().ReplicaWriteFailures);
        slot?.Free();
        if (taken > 0) waiting.Release(taken);
        await WaitForBackgroundWritesAsync(f.Client);
    }

    private async Task<(NanocachedClient Client, MockNode Primary, MockNode Added, List<string> Keys)>
        StartASlowFollowUpAsync()
    {
        MockNode primary = Own(new MockNode());
        MockNode refusing = Own(new MockNode());
        MockNode added = Own(new MockNode());
        MockDiscovery discovery = Own(new MockDiscovery(
            new List<(string, string)> { (Names[0], primary.Address), (Names[1], refusing.Address) }, 2));
        NanocachedClient client = await ConnectAsync(discovery, options => options.FireAndForgetReplicas = true);
        discovery.SetNodes(new List<(string, string)> { (Names[0], primary.Address), (Added, added.Address) });
        var before = new HashRing(Names);
        var after = new HashRing(new[] { Names[0], Added });
        List<string> keys = Enumerable.Range(0, 1000).Select(i => "k" + i)
            .Where(key => before.Owners(Encoding.UTF8.GetBytes(key), 2)[0] == Names[0]
                && after.Owners(Encoding.UTF8.GetBytes(key), 2)[0] == Names[0])
            .Take(2).ToList();
        added.DelaySets(1500);
        refusing.AnswerWrongNodeOnSetOnce();
        await client.SetAsync(keys[0], "old");
        await WaitForAsync(() => added.SetRequestCount == 1, "the follow-up to be sent");
        return (client, primary, added, keys);
    }

    [Fact]
    public async Task AWriteDoesNotWaitForAFollowUpBeingSent()
    {
        (NanocachedClient client, _, MockNode added, List<string> keys) = await StartASlowFollowUpAsync();
        var elapsed = System.Diagnostics.Stopwatch.StartNew();

        await client.SetAsync(keys[0], "new").WaitAsync(TimeSpan.FromSeconds(5));

        Assert.InRange(elapsed.ElapsedMilliseconds, 0, 700);
        await WaitForAsync(() => added.SetRequestCount == 2 && ValueOn(added, keys[0]) == "new", "the newer write");
    }

    [Fact]
    public async Task CallsThatAreNotAwaitedKeepTheirOrderWhileAFollowUpOfAnotherKeyIsBeingSent()
    {
        (NanocachedClient client, MockNode primary, _, List<string> keys) = await StartASlowFollowUpAsync();

        Task first = client.SetManyAsync(new Dictionary<string, string> { [keys[0]] = "new", [keys[1]] = "first" });
        Task second = client.SetAsync(keys[1], "second");
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal("second", ValueOn(primary, keys[1]));
    }

    private sealed record Ranked(NanocachedClient Client, MockDiscovery Discovery, (string Name, MockNode Node)[] Nodes)
    {
        public async Task DropFirstAsync(int count)
        {
            Discovery.SetNodes(Nodes.Skip(count).Select(n => (n.Name, n.Node.Address)).ToList());
            await Task.Delay(250);
            await RefreshAsync(Client);
        }
    }

    private const string Key = "k";

    private async Task<Ranked> StartThreeRankedNodesAsync(Action<NanocachedClient.Options>? configure = null)
    {
        IReadOnlyList<string> ranked =
            new HashRing(new[] { "n-one", "n-two", "n-three" }).Owners(Encoding.UTF8.GetBytes(Key), 3);
        (string Name, MockNode Node)[] nodes = ranked.Select(name => (name, Own(new MockNode()))).ToArray();
        MockDiscovery discovery = Own(new MockDiscovery(nodes.Select(n => (n.Name, n.Node.Address)).ToList(), 2));
        return new Ranked(await ConnectAsync(discovery, configure), discovery, nodes);
    }

    [Fact]
    public async Task GetManyAsksThePromotedOwnerWhenARefreshDropsThePrimaryMidCall()
    {
        Ranked cluster = await StartThreeRankedNodesAsync();
        Store(cluster.Nodes[1].Node, Key, "v");
        MockNode dropped = cluster.Nodes[0].Node;
        dropped.GoSilentAfterHandshake();
        Task<Dictionary<string, string>> read = cluster.Client.GetManyAsync(new[] { Key });
        await WaitForAsync(() => dropped.MultiGetRequestCount == 1, "the read to reach the old primary");

        await cluster.DropFirstAsync(1);

        Assert.Equal("v", (await read.WaitAsync(TimeSpan.FromSeconds(5))).GetValueOrDefault(Key));
    }

    [Fact]
    public async Task GetManyStillAsksTheReplicaWhenThePrimaryFailsButStaysListed()
    {
        Ranked cluster = await StartThreeRankedNodesAsync();
        Store(cluster.Nodes[1].Node, Key, "v");
        cluster.Nodes[0].Node.Dispose();

        Assert.Equal("v", (await cluster.Client.GetManyAsync(new[] { Key })).GetValueOrDefault(Key));
        Assert.Equal(0, cluster.Nodes[2].Node.MultiGetRequestCount);
    }

    [Theory]
    [InlineData("expiring touch")]
    [InlineData("expiring get and touch")]
    public async Task AnExpiringTouchReachesThePromotedOwnerWhenARefreshDropsThePrimaryMidCall(string call)
    {
        TimeSpan defaultTimeout = Connection.RequestTimeout;
        Connection.RequestTimeout = TimeSpan.FromMilliseconds(600);
        try
        {
            Ranked cluster = await StartThreeRankedNodesAsync();
            foreach ((_, MockNode node) in cluster.Nodes) Store(node, Key, "v");
            MockNode dropped = cluster.Nodes[0].Node;
            dropped.GoSilentAfterHandshake();
            Task touch = Writes[call](cluster.Client, Key, "");
            await WaitForAsync(() => dropped.TouchFrames.Count == 1, "the touch to reach the old primary");

            await cluster.DropFirstAsync(1);

            ConnectionLostException lost = await Assert.ThrowsAsync<ConnectionLostException>(
                () => touch.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(lost.TimedOut, $"want the request timeout of the dropped primary, got: {lost.Message}");
            Assert.Null(ValueOn(cluster.Nodes[1].Node, Key));
            Assert.Null(ValueOn(cluster.Nodes[2].Node, Key));
        }
        finally
        {
            Connection.RequestTimeout = defaultTimeout;
        }
    }

    [Fact]
    public async Task ADeleteReachesTheLastOwnerWhenRefreshesDropBothPrimariesItWasSentTo()
    {
        Ranked cluster = await StartThreeRankedNodesAsync();
        foreach ((_, MockNode node) in cluster.Nodes) Store(node, Key, "v");
        cluster.Nodes[0].Node.GoSilentAfterHandshake();
        cluster.Nodes[1].Node.GoSilentAfterHandshake();
        Task<bool> delete = cluster.Client.DeleteAsync(Key);
        await WaitForAsync(() => cluster.Nodes[0].Node.DeleteRequestCount == 1, "the delete to reach the first primary");
        await cluster.DropFirstAsync(1);
        await WaitForAsync(() => cluster.Nodes[1].Node.DeleteRequestCount == 1, "the retry to reach the second primary");

        await cluster.DropFirstAsync(2);

        await Assert.ThrowsAsync<ConnectionLostException>(() => delete.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Null(ValueOn(cluster.Nodes[2].Node, Key));
    }

    private static WriteOrder.WriteCall AnsweredWrite(NanocachedClient client)
    {
        WriteOrder.WriteCall call = client.BeginWrite(Array.Empty<byte>(), new[] { Encoding.UTF8.GetBytes(Key) }, writes: true);
        call.Settle(wrote: true);
        return call;
    }

    [Fact]
    public async Task ADeleteThatNeverReachedTheNewPrimaryDoesNotStopAnOlderLegToIt()
    {
        Ranked cluster = await StartThreeRankedNodesAsync(options => options.FireAndForgetReplicas = true);
        (string promotedName, MockNode promoted) = cluster.Nodes[1];
        Store(promoted, Key, "held before");
        using WriteOrder.WriteCall earlier = AnsweredWrite(cluster.Client);
        MockNode dropped = cluster.Nodes[0].Node;
        dropped.GoSilentAfterHandshake();
        Task<bool> delete = cluster.Client.DeleteAsync(Key);
        await WaitForAsync(() => dropped.DeleteRequestCount == 1, "the delete to reach the old primary");
        promoted.Dispose();

        await cluster.DropFirstAsync(1);

        await Assert.ThrowsAsync<ConnectionLostException>(() => delete.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal("held before", ValueOn(promoted, Key));
        Assert.True(earlier.LegTo(promotedName)!());
    }

    [Theory]
    [InlineData("incr")]
    [InlineData("replaceIfPresent")]
    [InlineData("deleteIfMatches")]
    public async Task AnOlderLegIsLeftOutOnceTheReplyToALaterCallIsLost(string later)
    {
        Ranked cluster = await StartThreeRankedNodesAsync(options => options.FireAndForgetReplicas = true);
        (string primaryName, MockNode primary) = cluster.Nodes[0];
        using WriteOrder.WriteCall earlier = AnsweredWrite(cluster.Client);
        primary.GoSilentAfterHandshake();
        Task call = later switch
        {
            "incr" => cluster.Client.IncrAsync(Key, 1),
            "replaceIfPresent" => cluster.Client.ReplaceIfPresentAsync(Key, "2"),
            "deleteIfMatches" => cluster.Client.DeleteIfMatchesAsync(
                Key, NanocachedClient.ContentDigest(Encoding.UTF8.GetBytes("1"))),
            _ => throw new ArgumentOutOfRangeException(nameof(later)),
        };
        await WaitForAsync(
            () => primary.IncrRequestCount + primary.CasRequestCount + primary.CasDeleteRequestCount == 1,
            "the call to reach the primary");

        primary.DropConnections();

        await Assert.ThrowsAsync<ConnectionLostException>(() => call.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.False(earlier.LegTo(primaryName)!());
    }

    [Fact]
    public async Task ReadRepairProbesANewPrimaryThatJoinedWhileTheOldOneAnsweredAMiss()
    {
        MockNode old = Own(new MockNode());
        MockNode leaving = Own(new MockNode());
        MockNode added = Own(new MockNode());
        MockDiscovery discovery = Own(new MockDiscovery(
            new List<(string, string)> { (Names[0], old.Address), (Names[1], leaving.Address) }, 2));
        NanocachedClient client = await ConnectAsync(discovery, options => options.ReadRepair = true);
        string key = KeysThatMoveToTheAddedNode(1)[0];
        old.DelayGets(300);
        Store(added, key, "v");
        discovery.SetNodes(new List<(string, string)> { (Names[0], old.Address), (Added, added.Address) });
        Task<string?> read = client.GetAsync(key);
        await WaitForAsync(() => old.GetCount == 1, "the read to reach the old primary");

        await RefreshAsync(client);

        Assert.Equal("v", await read.WaitAsync(TimeSpan.FromSeconds(5)));
        await WaitForBackgroundWritesAsync(client);
        Assert.Null(ValueOn(old, key));
        Assert.Equal(0, added.SetRequestCount);
        Assert.Equal(0, added.CasRequestCount);
    }
}
