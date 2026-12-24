using System.Diagnostics;
using System.Reflection;
using Xunit;

namespace Nanocached.Tests;

[Collection(DialSettings.CollectionName)]
public class StaleRefreshTests
{
    private static void AgeNodeList(NanocachedClient client) =>
        typeof(NanocachedClient)
            .GetField("_lastFetch", BindingFlags.NonPublic | BindingFlags.Instance)!
            .SetValue(client, Stopwatch.GetTimestamp() - 60 * Stopwatch.Frequency);

    private static async Task WaitForAsync(Func<bool> condition, string what)
    {
        var waited = Stopwatch.StartNew();
        while (!condition())
        {
            Assert.True(waited.Elapsed < TimeSpan.FromSeconds(8), "timed out waiting for " + what);
            await Task.Delay(10);
        }
    }

    [Fact]
    public async Task ASilentFirstDiscoveryAddressDoesNotStallOperations()
    {
        using var node = new MockNode();
        var roster = new List<(string, string)> { ("n1", node.Address) };
        using var first = new MockDiscovery(roster);
        using var second = new MockDiscovery(roster);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            new() { Addresses = { ("127.0.0.1", first.Port), ("127.0.0.1", second.Port) } });
        first.LaterListDelayMillis = 20_000;
        AgeNodeList(client);

        var elapsed = Stopwatch.StartNew();
        await Task.WhenAll(Enumerable.Range(0, 50).Select(_ => client.GetAsync("k")));
        Assert.True(elapsed.Elapsed < TimeSpan.FromSeconds(1), $"50 concurrent gets took {elapsed.Elapsed}");

        FieldInfo running = typeof(NanocachedClient)
            .GetField("_staleRefresh", BindingFlags.NonPublic | BindingFlags.Instance)!;
        await WaitForAsync(
            () => second.ConnectionCount == 1 && running.GetValue(client) is null, "the refresh to end");
        Assert.Equal(2, first.ConnectionCount);

        AgeNodeList(client);
        await client.GetAsync("k");
        await WaitForAsync(() => second.ConnectionCount == 2, "a refresh from the address that last answered");
        Assert.Equal(2, first.ConnectionCount);
    }

    [Fact]
    public async Task AClearOnAStaleListReachesANodeThatJoinedSince()
    {
        using var node = new MockNode();
        using var joined = new MockNode();
        using var discovery = new MockDiscovery(new List<(string, string)> { ("n1", node.Address) });
        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            new() { Addresses = { ("127.0.0.1", discovery.Port) } });
        discovery.SetNodes(new List<(string, string)> { ("n1", node.Address), ("joined", joined.Address) });
        discovery.LaterListDelayMillis = 200;
        AgeNodeList(client);

        await client.ClearAllAsync();

        Assert.Equal(1, joined.ClearAllRequestCount);
    }

    [Fact]
    public async Task AWriteOnAStaleListReachesTheOwnerThatReplacedADeadReplica()
    {
        using var primary = new MockNode();
        var replica = new MockNode();
        using var replacement = new MockNode();
        using var discovery = new MockDiscovery(
            new List<(string, string)> { ("n1", primary.Address), ("n2", replica.Address) }, 2);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            new() { Addresses = { ("127.0.0.1", discovery.Port) } });
        string key = Enumerable.Range(0, 100).Select(i => "k" + i)
            .First(k => new HashRing(["n1", "n2"]).Owners(System.Text.Encoding.UTF8.GetBytes(k), 1)[0] == "n1");
        replica.Dispose();
        discovery.SetNodes(new List<(string, string)> { ("n1", primary.Address), ("n3", replacement.Address) });
        discovery.LaterListDelayMillis = 300;
        AgeNodeList(client);

        await client.SetAsync(key, "v");

        Assert.True(replacement.Store.ContainsKey(MockNode.KeyOf(System.Text.Encoding.UTF8.GetBytes(key))), "the replacement owner was never sent the write");
    }

    [Fact]
    public async Task AClearWaitsForARefreshStillDialingNewNodes()
    {
        using var node = new MockNode();
        using var joined = new MockNode();
        using var discovery = new MockDiscovery(new List<(string, string)> { ("n1", node.Address) });
        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            new() { Addresses = { ("127.0.0.1", discovery.Port) } });
        var silent = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
        silent.Start();
        try
        {
            string silentAddress = "127.0.0.1:" + ((System.Net.IPEndPoint)silent.LocalEndpoint).Port;
            discovery.SetNodes(new List<(string, string)>
            {
                ("n1", node.Address), ("joined", joined.Address), ("silent", silentAddress),
            });
            AgeNodeList(client);
            await client.GetAsync("k");
            await WaitForAsync(() => joined.ConnectionCount >= 1, "the refresh to dial the new nodes");

            await Assert.ThrowsAnyAsync<NanocachedException>(() => client.ClearAllAsync());

            Assert.True(joined.ClearAllRequestCount >= 1, "the joined node was never cleared");
        }
        finally
        {
            silent.Stop();
        }
    }

    [Fact]
    public async Task APutIfAbsentOnAStaleListGoesToTheCurrentPrimary()
    {
        using var old = new MockNode();
        using var current = new MockNode();
        using var discovery = new MockDiscovery(new List<(string, string)> { ("old", old.Address) });
        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            new() { Addresses = { ("127.0.0.1", discovery.Port) } });
        discovery.SetNodes(new List<(string, string)> { ("current", current.Address) });
        discovery.LaterListDelayMillis = 200;
        AgeNodeList(client);

        Assert.True(await client.PutIfAbsentAsync("k", "v"));

        Assert.Empty(old.Store);
        Assert.Single(current.Store);
    }
}
