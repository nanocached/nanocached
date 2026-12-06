using System.Reflection;
using System.Text;
using Xunit;

namespace Nanocached.Tests;

/// <summary>
/// Issue #2308: a replica leg that answers <c>W</c> refreshes the node list
/// once and sends the write to the owners the refreshed list adds. Issue
/// #2332: so does one that fails with a connection error because a refresh
/// dropped its member (and closed that member's connection).
/// </summary>
[Collection(DialSettings.CollectionName)]
public sealed class ReplicaWFollowUpTests : IDisposable
{
    private static readonly string[] Names =
    {
        "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6",
        "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47",
    };

    private const string Added = "a9e1c3d5-2f4b-4a6c-8e0d-1b3c5d7e9f20";

    private readonly MockNode _primary = new();
    private readonly MockNode _replica = new();
    private readonly MockDiscovery _discovery;
    private readonly List<IDisposable> _disposables = new();

    public ReplicaWFollowUpTests()
    {
        _discovery = new MockDiscovery(
            new List<(string, string)> { (Names[0], _primary.Address), (Names[1], _replica.Address) }, 2);
    }

    public void Dispose()
    {
        for (int i = _disposables.Count - 1; i >= 0; i--) _disposables[i].Dispose();
        _discovery.Dispose();
        _primary.Dispose();
        _replica.Dispose();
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

    /// <summary>Keys whose primary is Names[0] under the two-node list, so
    /// Names[1] is a replica of each.</summary>
    private static List<string> KeysWithPrimaryZero(int count)
    {
        var ring = new HashRing(Names);
        var keys = new List<string>();
        for (int i = 0; keys.Count < count; i++)
        {
            string key = "k" + i;
            if (ring.Owners(Encoding.UTF8.GetBytes(key), 2)[0] == Names[0]) keys.Add(key);
        }
        return keys;
    }

    private static Dictionary<string, string> ValuesFor(IEnumerable<string> keys) =>
        keys.ToDictionary(key => key, _ => "v");

    private static bool Holds(MockNode node, string key) =>
        node.Store.ContainsKey(MockNode.KeyOf(Encoding.UTF8.GetBytes(key)));

    private static string? ValueOn(MockNode node, string key) =>
        node.Store.TryGetValue(MockNode.KeyOf(Encoding.UTF8.GetBytes(key)), out byte[]? value)
            ? Encoding.UTF8.GetString(value)
            : null;

    private async Task<NanocachedClient> ConnectAsync(bool fireAndForgetReplicas = false, MockDiscovery? discovery = null)
    {
        NanocachedClient client = await NanocachedClient.ConnectAsync(new()
        {
            Addresses = { ("127.0.0.1", (discovery ?? _discovery).Port) },
            FireAndForgetReplicas = fireAndForgetReplicas,
        });
        _disposables.Add(client);
        // Past the minimum interval between forced refreshes, so the
        // follow-up's refresh is not folded into the bootstrap fetch.
        await Task.Delay(250);
        return client;
    }

    private MockNode StartNode()
    {
        var node = new MockNode();
        _disposables.Add(node);
        return node;
    }

    /// <summary>Lists a new node in place of the replica; the client keeps
    /// the two-node list until it refreshes.</summary>
    private MockNode SwapInAdded()
    {
        MockNode added = StartNode();
        _discovery.SetNodes(new List<(string, string)> { (Names[0], _primary.Address), (Added, added.Address) });
        return added;
    }

    /// <summary>Lists two new nodes in place of both, so both owners of
    /// every key change.</summary>
    private MockNode[] SwapInTwoNew()
    {
        MockNode first = StartNode();
        MockNode second = StartNode();
        _discovery.SetNodes(new List<(string, string)> { ("new-one", first.Address), ("new-two", second.Address) });
        return new[] { first, second };
    }

    private static void RefuseFrames(MockNode node, int frames)
    {
        for (int i = 0; i < frames; i++) node.AnswerWrongNodeOnce();
    }

    /// <summary>Waits, bounded, until every background replica write of
    /// <paramref name="client"/> (follow-ups included: they run in the leg)
    /// has released its permit.</summary>
    private static Task DrainBackgroundAsync(NanocachedClient client)
    {
        var permits = (SemaphoreSlim)typeof(NanocachedClient)
            .GetField("_backgroundReplicaPermits", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(client)!;
        int count = (int)typeof(NanocachedClient)
            .GetField("_backgroundReplicaPermitCount", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(client)!;
        return WaitForAsync(() => permits.CurrentCount == count, "the background replica writes");
    }

    [Fact]
    public async Task ARefusedSetReachesTheAddedOwnerBeforeTheCallReturns()
    {
        string key = KeysWithPrimaryZero(1)[0];
        NanocachedClient client = await ConnectAsync();
        _replica.AnswerWrongNodeOnSetOnce();
        MockNode added = SwapInAdded();

        await client.SetAsync(key, "v");
        Assert.Equal("v", ValueOn(added, key));
        Assert.True(Holds(_primary, key));
        Assert.False(Holds(_replica, key));
        Assert.Equal(1, client.Stats().ReplicaWriteFailures);
    }

    [Fact]
    public async Task SendsNothingMoreWhenTheRefreshedListIsUnchangedForOneNodeListFetch()
    {
        string key = KeysWithPrimaryZero(1)[0];
        NanocachedClient client = await ConnectAsync();
        _replica.AnswerWrongNodeOnSetOnce();
        int fetches = _discovery.ConnectionCount;

        await client.SetAsync(key, "v");
        Assert.Equal(fetches + 1, _discovery.ConnectionCount);
        Assert.Equal(1, _replica.SetRequestCount);
        Assert.Equal(1, _primary.SetRequestCount);
        Assert.Equal(1, client.Stats().ReplicaWriteFailures);
    }

    [Fact]
    public async Task AnIncrementsReplicatedResultReachesTheAddedOwner()
    {
        string key = KeysWithPrimaryZero(1)[0];
        NanocachedClient client = await ConnectAsync();
        await client.SetAsync(key, "41");
        _replica.AnswerWrongNodeOnSetOnce();
        MockNode added = SwapInAdded();

        Assert.Equal(42, await client.IncrAsync(key, 1));
        Assert.Equal("42", ValueOn(added, key));
    }

    [Fact]
    public async Task ADeleteReachesTheAddedOwner()
    {
        string key = KeysWithPrimaryZero(1)[0];
        NanocachedClient client = await ConnectAsync();
        await client.SetAsync(key, "v");
        _replica.AnswerWrongNodeOnce();
        MockNode added = SwapInAdded();
        added.Store[MockNode.KeyOf(Encoding.UTF8.GetBytes(key))] = Encoding.UTF8.GetBytes("stale");

        Assert.True(await client.DeleteAsync(key));
        Assert.False(Holds(added, key), "the added owner kept the deleted key");
    }

    [Fact]
    public async Task AConditionalWritesResultReachesTheAddedOwner()
    {
        string key = KeysWithPrimaryZero(1)[0];
        NanocachedClient client = await ConnectAsync();
        _replica.AnswerWrongNodeOnSetOnce();
        MockNode added = SwapInAdded();

        Assert.True(await client.PutIfAbsentAsync(key, "v"));
        Assert.Equal("v", ValueOn(added, key));
    }

    [Fact]
    public async Task ARefusedBatchedSetReachesTheAddedOwnerInBatchedFrames()
    {
        List<string> keys = KeysWithPrimaryZero(3000);
        NanocachedClient client = await ConnectAsync();
        RefuseFrames(_replica, 1000);
        MockNode added = SwapInAdded();

        await client.SetManyAsync(ValuesFor(keys));
        foreach (string key in keys) Assert.True(Holds(added, key), $"{key} missing on the added owner");
        Assert.True(
            added.MultiSetRequestCount <= _replica.MultiSetRequestCount,
            $"{added.MultiSetRequestCount} o frames for the added owner, the batch's own chunking took "
            + _replica.MultiSetRequestCount);
        Assert.Equal(0, added.SetRequestCount);
    }

    [Fact]
    public async Task ARefusedBatchedTouchReachesTheAddedOwner()
    {
        List<string> keys = KeysWithPrimaryZero(20);
        NanocachedClient client = await ConnectAsync();
        await client.SetManyAsync(ValuesFor(keys));
        _replica.AnswerWrongNodeOnce();
        MockNode added = SwapInAdded();

        await client.TouchManyAsync(keys, 30);
        MockNode.MultiTouchFrame frame = Assert.Single(added.MultiTouchFrames);
        Assert.Equal(keys.OrderBy(k => k, StringComparer.Ordinal), frame.Keys.OrderBy(k => k, StringComparer.Ordinal));
        Assert.Equal(30, frame.Ttl);
    }

    [Fact]
    public async Task ARefusedExpiringBatchedTouchExpiresTheKeysOnTheAddedOwner()
    {
        List<string> keys = KeysWithPrimaryZero(20);
        NanocachedClient client = await ConnectAsync();
        await client.SetManyAsync(ValuesFor(keys));
        _replica.AnswerWrongNodeOnce();
        MockNode added = SwapInAdded();

        await client.TouchManyAsync(keys, 0);
        MockNode.MultiTouchFrame frame = Assert.Single(added.MultiTouchFrames);
        Assert.Equal(keys.OrderBy(k => k, StringComparer.Ordinal), frame.Keys.OrderBy(k => k, StringComparer.Ordinal));
        Assert.Equal(0, frame.Ttl);
    }

    [Fact]
    public async Task ARefusedFireAndForgetLegFollowsUpInTheBackground()
    {
        string key = KeysWithPrimaryZero(1)[0];
        NanocachedClient client = await ConnectAsync(fireAndForgetReplicas: true);
        _replica.AnswerWrongNodeOnSetOnce();
        MockNode added = SwapInAdded();

        await client.SetAsync(key, "v");
        await WaitForAsync(() => Holds(added, key), "the detached leg's follow-up");
    }

    [Fact]
    public async Task ARefusedFireAndForgetBatchedSetFollowsUpInTheBackground()
    {
        List<string> keys = KeysWithPrimaryZero(500);
        NanocachedClient client = await ConnectAsync(fireAndForgetReplicas: true);
        RefuseFrames(_replica, 100);
        MockNode added = SwapInAdded();

        await client.SetManyAsync(ValuesFor(keys));
        await WaitForAsync(() => keys.All(key => Holds(added, key)), "the detached legs' follow-ups");
    }

    [Fact]
    public async Task AFireAndForgetFollowUpRoutesByItsOwnCopyOfAKeyTheCallerReuses()
    {
        // Three nodes after the swap, so a key's owners depend on its bytes:
        // the caller overwrites its key buffer once SetAsync has returned
        // (the replica's reply is held back until then), and the detached
        // follow-up must still route the key it sent.
        MockNode other = StartNode();
        var newRing = new HashRing(new[] { Names[0], Added, "other" });
        IEnumerable<string> candidates = Enumerable.Range(0, 1000).Select(i => $"key-{i:D4}");
        string key = candidates.First(c => newRing.Owners(Encoding.UTF8.GetBytes(c), 2).Contains(Added));
        string reused = candidates.First(c => !newRing.Owners(Encoding.UTF8.GetBytes(c), 2).Contains(Added));
        NanocachedClient client = await ConnectAsync(fireAndForgetReplicas: true);
        _replica.AnswerWrongNodeOnSetOnce();
        _replica.DelaySets(300);
        MockNode added = StartNode();
        _discovery.SetNodes(new List<(string, string)>
        {
            (Names[0], _primary.Address), (Added, added.Address), ("other", other.Address),
        });

        byte[] buffer = Encoding.UTF8.GetBytes(key);
        await client.SetAsync(buffer, Encoding.UTF8.GetBytes("v"));
        Encoding.UTF8.GetBytes(reused).CopyTo(buffer, 0);
        await DrainBackgroundAsync(client);
        Assert.Equal("v", ValueOn(added, key));
    }

    [Fact]
    public async Task ASetWhosePrimaryAndReplicaBothRefuseReachesEachNewOwnerOnce()
    {
        // The primary's W reruns the write over the refreshed list, which
        // reaches the new owners itself: the replica's refusal must not send
        // it to them as well.
        string key = KeysWithPrimaryZero(1)[0];
        NanocachedClient client = await ConnectAsync();
        _primary.AnswerWrongNodeOnSetOnce();
        _replica.AnswerWrongNodeOnSetOnce();
        MockNode[] newOwners = SwapInTwoNew();

        await client.SetAsync(key, "v");
        foreach (MockNode node in newOwners)
        {
            Assert.True(Holds(node, key));
            Assert.Equal(1, node.SetRequestCount);
        }
    }

    [Fact]
    public async Task ABatchedSetWhosePrimaryAndReplicaBothRefuseReachesEachNewOwnerOnce()
    {
        List<string> keys = KeysWithPrimaryZero(20);
        NanocachedClient client = await ConnectAsync();
        _primary.AnswerWrongNodeOnce();
        _replica.AnswerWrongNodeOnce();
        MockNode[] newOwners = SwapInTwoNew();

        await client.SetManyAsync(ValuesFor(keys));
        foreach (MockNode node in newOwners)
        {
            foreach (string key in keys) Assert.True(Holds(node, key), $"{key} missing on a new owner");
            Assert.Equal(1, node.MultiSetRequestCount);
        }
    }

    [Fact]
    public async Task AFireAndForgetSetWhosePrimaryAndReplicaBothRefuseReachesEachNewOwnerOnce()
    {
        // The detached leg waits for the primary's outcome and does not
        // follow up after a failed one.
        string key = KeysWithPrimaryZero(1)[0];
        NanocachedClient client = await ConnectAsync(fireAndForgetReplicas: true);
        _primary.AnswerWrongNodeOnSetOnce();
        _replica.AnswerWrongNodeOnSetOnce();
        // The replica's refusal arrives first, so a leg that did not wait
        // would claim the new owners before the retry.
        _primary.DelaySets(300);
        MockNode[] newOwners = SwapInTwoNew();

        await client.SetAsync(key, "v");
        await DrainBackgroundAsync(client);
        foreach (MockNode node in newOwners)
        {
            Assert.True(Holds(node, key));
            Assert.Equal(1, node.SetRequestCount);
        }
    }

    [Fact]
    public async Task AFireAndForgetBatchedSetWhosePrimaryAndReplicaBothRefuseReachesEachNewOwnerOnce()
    {
        // The detached leg follows up only after the passes, so its claim
        // sees what the retry pass sent.
        List<string> keys = KeysWithPrimaryZero(20);
        NanocachedClient client = await ConnectAsync(fireAndForgetReplicas: true);
        _primary.AnswerWrongNodeOnce();
        _replica.AnswerWrongNodeOnce();
        // The replica's refusal arrives first, so a leg that did not wait
        // would claim the new owners before the retry pass.
        _primary.DelayMultiSets(300);
        MockNode[] newOwners = SwapInTwoNew();

        await client.SetManyAsync(ValuesFor(keys));
        await DrainBackgroundAsync(client);
        foreach (MockNode node in newOwners)
        {
            foreach (string key in keys) Assert.True(Holds(node, key), $"{key} missing on a new owner");
            Assert.Equal(1, node.MultiSetRequestCount);
        }
    }

    [Fact]
    public async Task TwoRefusingFireAndForgetReplicasSendToTheAddedOwnerOnce()
    {
        string[] names = { "n-one", "n-two", "n-three" };
        var nodes = names.ToDictionary(name => name, _ => StartNode());
        MockNode added = StartNode();
        var three = new MockDiscovery(names.Select(name => (name, nodes[name].Address)).ToList(), 3);
        _disposables.Add(three);
        NanocachedClient client = await ConnectAsync(fireAndForgetReplicas: true, discovery: three);
        const string key = "shared-key";
        IReadOnlyList<string> owners = new HashRing(names).Owners(Encoding.UTF8.GetBytes(key), 3);
        foreach (string owner in owners.Skip(1)) nodes[owner].AnswerWrongNodeOnSetOnce();
        three.SetNodes(new List<(string, string)>
        {
            (owners[0], nodes[owners[0]].Address), (owners[1], nodes[owners[1]].Address), (Added, added.Address),
        });

        await client.SetAsync(key, "v");
        await DrainBackgroundAsync(client);
        Assert.True(Holds(added, key));
        Assert.Equal(1, added.SetRequestCount);
        Assert.Equal(2, client.Stats().ReplicaWriteFailures);
    }

    // Issue #2332: a leg failed by the refresh that dropped its member.

    private static readonly TimeSpan CallBound = TimeSpan.FromSeconds(5);

    /// <summary>The replica has taken the leg's frame and does not answer;
    /// discovery has replaced it. A forced refresh installs the new list
    /// and closes the replica's connection, failing the leg.</summary>
    private static async Task DropTheReplicaMidLegAsync(NanocachedClient client, Func<bool> arrived)
    {
        await WaitForAsync(arrived, "the replica leg to reach the replica");
        var refresh = (Task)typeof(NanocachedClient)
            .GetMethod("MaybeRefreshAsync", BindingFlags.NonPublic | BindingFlags.Instance)!
            .Invoke(client, new object[] { true })!;
        await refresh.WaitAsync(CallBound);
    }

    private static void Seed(MockNode node, IEnumerable<string> keys)
    {
        foreach (string key in keys) node.Store[MockNode.KeyOf(Encoding.UTF8.GetBytes(key))] = Encoding.UTF8.GetBytes("v");
    }

    [Fact]
    public async Task ASetWhoseReplicaIsDroppedMidLegReachesTheAddedOwner()
    {
        string key = KeysWithPrimaryZero(1)[0];
        NanocachedClient client = await ConnectAsync();
        _replica.GoSilentAfterHandshake();
        MockNode added = SwapInAdded();

        Task call = client.SetAsync(key, "v");
        await DropTheReplicaMidLegAsync(client, () => _replica.SetRequestCount >= 1);
        await call.WaitAsync(CallBound);
        Assert.Equal("v", ValueOn(added, key));
        Assert.True(Holds(_primary, key));
        Assert.Equal(1, client.Stats().ReplicaWriteFailures);
    }

    [Fact]
    public async Task ADeleteWhoseReplicaIsDroppedMidLegReachesTheAddedOwner()
    {
        string key = KeysWithPrimaryZero(1)[0];
        NanocachedClient client = await ConnectAsync();
        MockNode added = StartNode();
        foreach (MockNode node in new[] { _primary, _replica, added }) Seed(node, new[] { key });
        _replica.GoSilentAfterHandshake();
        _discovery.SetNodes(new List<(string, string)> { (Names[0], _primary.Address), (Added, added.Address) });

        Task<bool> call = client.DeleteAsync(key);
        await DropTheReplicaMidLegAsync(client, () => _replica.DeleteRequestCount >= 1);
        Assert.True(await call.WaitAsync(CallBound));
        Assert.False(Holds(added, key), "the added owner kept the deleted key");
        Assert.False(Holds(_primary, key));
    }

    [Fact]
    public async Task AnIncrementsResultWhoseReplicaIsDroppedMidLegReachesTheAddedOwner()
    {
        string key = KeysWithPrimaryZero(1)[0];
        NanocachedClient client = await ConnectAsync();
        await client.SetAsync(key, "41").WaitAsync(CallBound);
        _replica.GoSilentAfterHandshake();
        MockNode added = SwapInAdded();
        int sets = _replica.SetRequestCount;

        Task<long?> call = client.IncrAsync(key, 1);
        await DropTheReplicaMidLegAsync(client, () => _replica.SetRequestCount > sets);
        Assert.Equal(42, await call.WaitAsync(CallBound));
        Assert.Equal("42", ValueOn(added, key));
    }

    [Fact]
    public async Task AFireAndForgetLegDroppedMidLegFollowsUpInTheBackground()
    {
        string key = KeysWithPrimaryZero(1)[0];
        NanocachedClient client = await ConnectAsync(fireAndForgetReplicas: true);
        _replica.GoSilentAfterHandshake();
        MockNode added = SwapInAdded();

        await client.SetAsync(key, "v").WaitAsync(CallBound);
        await DropTheReplicaMidLegAsync(client, () => _replica.SetRequestCount >= 1);
        await WaitForAsync(() => Holds(added, key), "the detached leg's follow-up");
    }

    [Fact]
    public async Task ABatchedSetWhoseReplicaIsDroppedMidLegReachesTheAddedOwner()
    {
        List<string> keys = KeysWithPrimaryZero(50);
        NanocachedClient client = await ConnectAsync();
        _replica.GoSilentAfterHandshake();
        MockNode added = SwapInAdded();

        Task call = client.SetManyAsync(ValuesFor(keys));
        await DropTheReplicaMidLegAsync(client, () => _replica.MultiSetRequestCount >= 1);
        await call.WaitAsync(CallBound);
        foreach (string key in keys) Assert.True(Holds(added, key), $"{key} missing on the added owner");
    }

    [Fact]
    public async Task AFireAndForgetBatchedSetDroppedMidLegFollowsUpInTheBackground()
    {
        List<string> keys = KeysWithPrimaryZero(50);
        NanocachedClient client = await ConnectAsync(fireAndForgetReplicas: true);
        _replica.GoSilentAfterHandshake();
        MockNode added = SwapInAdded();

        await client.SetManyAsync(ValuesFor(keys)).WaitAsync(CallBound);
        await DropTheReplicaMidLegAsync(client, () => _replica.MultiSetRequestCount >= 1);
        await WaitForAsync(() => keys.All(key => Holds(added, key)), "the detached leg's follow-up");
    }

    [Theory]
    [InlineData(30)]
    [InlineData(0)]
    public async Task ABatchedTouchWhoseReplicaIsDroppedMidLegReachesTheAddedOwner(long ttl)
    {
        List<string> keys = KeysWithPrimaryZero(4);
        Seed(_primary, keys);
        Seed(_replica, keys);
        NanocachedClient client = await ConnectAsync();
        _replica.GoSilentAfterHandshake();
        MockNode added = SwapInAdded();

        Task call = client.TouchManyAsync(keys, ttl);
        await DropTheReplicaMidLegAsync(client, () => _replica.MultiTouchFrames.Count >= 1);
        await call.WaitAsync(CallBound);
        MockNode.MultiTouchFrame frame = Assert.Single(added.MultiTouchFrames);
        Assert.Equal(keys.OrderBy(k => k, StringComparer.Ordinal), frame.Keys.OrderBy(k => k, StringComparer.Ordinal));
        Assert.Equal(ttl, frame.Ttl);
    }

    [Fact]
    public async Task ALegWhoseConnectionDropsWhileItsMemberStaysListedIsNotFollowedUp()
    {
        string key = KeysWithPrimaryZero(1)[0];
        NanocachedClient client = await ConnectAsync();
        _replica.GoSilentAfterHandshake();
        int fetches = _discovery.ConnectionCount;

        Task call = client.SetAsync(key, "v");
        await WaitForAsync(() => _replica.SetRequestCount >= 1, "the replica leg to reach the replica");
        // The leg's redial must fail too, or it would resend to the silent
        // replica and wait out the request timeout.
        _replica.RefuseHandshakes();
        _replica.DropConnections();
        await call.WaitAsync(CallBound);
        Assert.Equal(1, client.Stats().ReplicaWriteFailures);
        Assert.Equal(fetches, _discovery.ConnectionCount);
    }

    // Issue #2342: Close() does not wait out the primary's request timeout
    // for a detached follow-up still waiting on the primary's answer (or a
    // batch's passes).

    /// <summary>Closes <paramref name="client"/> while <paramref name="call"/>
    /// is in flight and asserts Close() returned within 2 s. The call
    /// itself may fail: Close() closes its connections.</summary>
    private async Task AssertCloseIsPromptAsync(NanocachedClient client, Task call)
    {
        _disposables.Remove(client);
        var watch = System.Diagnostics.Stopwatch.StartNew();
        await Task.Run(client.Close).WaitAsync(CallBound);
        watch.Stop();
        Assert.True(watch.Elapsed < TimeSpan.FromSeconds(2), $"Close() took {watch.Elapsed.TotalSeconds:F2} s");
        try
        {
            await call.WaitAsync(CallBound);
        }
        catch (Exception error) when (error is not TimeoutException)
        {
            // The in-flight call fails once Close() closes its connections.
        }
    }

    [Fact]
    public async Task CloseDoesNotWaitForASilentPrimaryBehindARefusedDetachedLeg()
    {
        string key = KeysWithPrimaryZero(1)[0];
        NanocachedClient client = await ConnectAsync(fireAndForgetReplicas: true);
        _primary.GoSilentAfterHandshake();
        _replica.AnswerWrongNodeOnSetOnce();
        MockNode added = SwapInAdded();

        Task call = client.SetAsync(key, "v");
        await WaitForAsync(() => _replica.SetRequestCount >= 1, "the replica leg to reach the replica");
        // The refused leg has had its answer before Close() starts.
        await Task.Delay(50);
        await AssertCloseIsPromptAsync(client, call);
        Assert.False(Holds(added, key), "a closing client followed up");
        Assert.Equal(0, added.SetRequestCount);
    }

    [Theory]
    [InlineData("SetMany")]
    [InlineData("TouchMany")]
    public async Task CloseDoesNotWaitForASilentPrimaryBehindARefusedDetachedBatchLeg(string op)
    {
        List<string> keys = KeysWithPrimaryZero(5);
        Seed(_primary, keys);
        Seed(_replica, keys);
        NanocachedClient client = await ConnectAsync(fireAndForgetReplicas: true);
        _primary.GoSilentAfterHandshake();
        _replica.AnswerWrongNodeOnce();
        MockNode added = SwapInAdded();

        Task call;
        Func<bool> arrived;
        if (op == "SetMany")
        {
            call = client.SetManyAsync(ValuesFor(keys));
            arrived = () => _replica.MultiSetRequestCount >= 1;
        }
        else
        {
            call = client.TouchManyAsync(keys, 30);
            arrived = () => _replica.MultiTouchFrames.Count >= 1;
        }
        await WaitForAsync(arrived, "the replica leg to reach the replica");
        // The refused leg has had its answer before Close() starts.
        await Task.Delay(50);
        await AssertCloseIsPromptAsync(client, call);
        Assert.Equal(0, added.MultiSetRequestCount + added.MultiTouchFrames.Count + added.SetRequestCount);
    }
    // A batch follows up only the keys whose primary answered them.

    [Fact]
    public async Task ABatchedSetDoesNotFollowUpAKeyWhosePrimaryRefusedBothPasses()
    {
        const string third = "c3d5e7f9-4a6b-4c8d-9e0f-2b4d6f8a0c13";
        // Keys whose primary is still Names[0] after the swap, so the retry
        // pass asks the same refusing primary.
        var afterSwap = new HashRing(new[] { Names[0], Added });
        List<string> keys = KeysWithPrimaryZero(40)
            .Where(key => afterSwap.Owners(Encoding.UTF8.GetBytes(key), 2)[0] == Names[0])
            .Take(5)
            .ToList();
        Assert.Equal(5, keys.Count);
        NanocachedClient client = await ConnectAsync();
        RefuseFrames(_primary, 2);
        _replica.AnswerWrongNodeOnce();
        MockNode added = SwapInAdded();
        // The added owner answers the retry pass late, past the minimum
        // interval between forced refreshes; meanwhile the list changes
        // again, so the follow-up's own refresh finds an owner the retry
        // pass never sent to.
        added.DelayMultiSets(600);
        MockNode later = StartNode();

        Task call = client.SetManyAsync(ValuesFor(keys));
        await WaitForAsync(() => added.MultiSetRequestCount >= 1, "the retry pass to reach the added owner");
        _discovery.SetNodes(new List<(string, string)> { (Names[0], _primary.Address), (third, later.Address) });
        await Assert.ThrowsAsync<WrongNodeException>(() => call.WaitAsync(CallBound));
        Assert.Equal(0, later.MultiSetRequestCount + later.SetRequestCount);
    }

    [Fact]
    public async Task ABatchedTouchWhosePrimaryAnsweredEnIsNotFollowedUp()
    {
        List<string> keys = KeysWithPrimaryZero(3);
        Seed(_primary, keys);
        Seed(_replica, keys);
        NanocachedClient client = await ConnectAsync();
        _primary.RejectMultiTouchLikeAnOldServer();
        _replica.AnswerWrongNodeOnce();
        MockNode added = SwapInAdded();

        await Assert.ThrowsAnyAsync<ServerTooOldException>(() => client.TouchManyAsync(keys, 30).WaitAsync(CallBound));
        Assert.Empty(added.MultiTouchFrames);
    }

    [Fact]
    public async Task AnExpiringBatchedTouchWhosePrimaryLostItsReplyIsFollowedUp()
    {
        // The primary may have expired the keys, so the replica fan-out
        // expires them on the other owners too; a replica that refused gets
        // the follow-up as for an answered key, or the added owner would
        // keep a value the caller expired.
        List<string> keys = KeysWithPrimaryZero(3);
        Seed(_primary, keys);
        Seed(_replica, keys);
        NanocachedClient client = await ConnectAsync();
        _primary.FailTouchAfterApplyOnce();
        _replica.AnswerWrongNodeOnce();
        MockNode added = SwapInAdded();

        await Assert.ThrowsAnyAsync<NanocachedException>(() => client.TouchManyAsync(keys, 0).WaitAsync(CallBound));
        MockNode.MultiTouchFrame frame = Assert.Single(added.MultiTouchFrames);
        Assert.Equal(keys.OrderBy(k => k, StringComparer.Ordinal), frame.Keys.OrderBy(k => k, StringComparer.Ordinal));
        Assert.Equal(0, frame.Ttl);
    }
}
