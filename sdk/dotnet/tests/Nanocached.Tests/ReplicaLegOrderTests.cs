using System.Text;
using Xunit;

namespace Nanocached.Tests;

public sealed class ReplicaLegOrderTests
{
    private const int Callers = 8;
    private const int KeysPerCaller = 1500;

    private static byte[] Bytes(string text) => Encoding.UTF8.GetBytes(text);

    private static Task WriteAsync(NanocachedClient client, string operation, string key, string value) =>
        operation switch
        {
            "set" => client.SetAsync(key, value),
            "delete" => client.DeleteAsync(key),
            "expiring touch" => client.TouchAsync(key, 0),
            "incr" => client.IncrAsync(key, 1),
            "setMany" => client.SetManyAsync(new Dictionary<string, string> { [key] = value }),
            _ => throw new ArgumentOutOfRangeException(nameof(operation)),
        };

    [Theory]
    [InlineData("set", "set", "2")]
    [InlineData("set", "delete", null)]
    [InlineData("delete", "set", "2")]
    [InlineData("set", "expiring touch", null)]
    [InlineData("set", "incr", "2")]
    [InlineData("set", "setMany", "2")]
    [InlineData("setMany", "set", "2")]
    public async Task BothOwnersEndWithTheLaterOfTwoWrites(string earlier, string later, string? expected)
    {
        using var one = new MockNode();
        using var two = new MockNode();
        using var discovery = new MockDiscovery(
            new List<(string, string)> { ("n1", one.Address), ("n2", two.Address) }, 2);
        var options = new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", discovery.Port) },
            FireAndForgetReplicas = true,
        };
        NanocachedClient client = await NanocachedClient.ConnectAsync(options);
        await Task.WhenAll(Enumerable.Range(0, Callers).Select(caller => Task.Run(async () =>
        {
            for (int i = 0; i < KeysPerCaller; i++)
            {
                await WriteAsync(client, earlier, $"k{caller}-{i}", "1");
                await WriteAsync(client, later, $"k{caller}-{i}", "2");
            }
        })));
        client.Close();

        Assert.Equal(0, client.Stats().ReplicaWriteFailures);
        int wrong = 0;
        for (int caller = 0; caller < Callers; caller++)
        {
            for (int i = 0; i < KeysPerCaller; i++)
            {
                foreach (MockNode node in new[] { one, two })
                {
                    string? value = node.Store.TryGetValue(MockNode.KeyOf(Bytes($"k{caller}-{i}")), out byte[]? stored)
                        ? Encoding.UTF8.GetString(stored)
                        : null;
                    if (value != expected) wrong++;
                }
            }
        }
        Assert.Equal(0, wrong);
    }

    [Theory]
    [InlineData("a later write sent to the same node", "k", true, false, "a", false)]
    [InlineData("a later write sent to another node", "k", true, false, "b", true)]
    [InlineData("a later write of another key", "x", true, false, "a", true)]
    [InlineData("a later touch that keeps the key", "k", false, false, "a", true)]
    [InlineData("a write that began before the first was answered", "k", true, true, "a", true)]
    public void ALegIsLeftOutOnlyBehindALaterWriteOfItsKeyToItsNode(
        string name, string key, bool writes, bool beganFirst, string node, bool sent)
    {
        var order = new WriteOrder();
        WriteOrder.WriteCall earlier = order.Begin(Bytes(""), new[] { Bytes("k") }, writes: true);
        WriteOrder.WriteCall? later = beganFirst ? order.Begin(Bytes(""), new[] { Bytes(key) }, writes) : null;
        earlier.Settle(wrote: true);
        later ??= order.Begin(Bytes(""), new[] { Bytes(key) }, writes);
        Func<bool> leg = earlier.LegTo("a")!;
        Assert.True(leg(), name + ": left out before the later call was sent");
        later.LegTo(node)!();
        Assert.True(leg() == sent, name);
        later.Dispose();
        earlier.Dispose();
        Assert.Equal(0, order.TrackedKeys);
    }

    [Theory]
    [InlineData("", false)]
    [InlineData("ns", true)]
    public void AClearOvertakesTheLegsOfItsNamespace(string cleared, bool sent)
    {
        var order = new WriteOrder();
        WriteOrder.WriteCall earlier = order.Begin(Bytes(""), new[] { Bytes("k") }, writes: true);
        earlier.Settle(wrote: true);
        order.BeginClear(Bytes(cleared)).LegTo("a")!();
        Assert.Equal(sent, earlier.LegTo("a")!());
    }

    [Fact]
    public void ABatchLegLeavesOutOnlyTheOvertakenKeys()
    {
        var order = new WriteOrder();
        byte[][] keys = { Bytes("a"), Bytes("b") };
        WriteOrder.WriteCall batch = order.Begin(Bytes(""), keys, writes: true);
        batch.Settle(wrote: true);
        order.Begin(Bytes(""), new[] { keys[1] }, writes: true).LegTo("n")!();
        WriteOrder.BatchAdmission leg = batch.BatchLegTo("n", Bytes(""))!;
        Assert.False(leg.Check(keys));
        Assert.Equal(new[] { false, true }, keys.Select(leg.Overtaken));
        Assert.True(leg.Check(new[] { keys[0] }));
    }

    [Theory]
    [InlineData("incr", false)]
    [InlineData("replaceIfPresent", false)]
    [InlineData("deleteIfMatches", false)]
    [InlineData("getAndTouch", false)]
    [InlineData("getManyAndTouch", false)]
    [InlineData("touchMany", false)]
    [InlineData("a refused putIfAbsent", true)]
    public async Task AnOlderLegIsLeftOutOnceALaterCallHasWrittenOnItsNode(string later, bool sent)
    {
        using var one = new MockNode();
        using var two = new MockNode();
        using var discovery = new MockDiscovery(
            new List<(string, string)> { ("n1", one.Address), ("n2", two.Address) }, 2);
        NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
        {
            Addresses = { ("127.0.0.1", discovery.Port) },
            FireAndForgetReplicas = true,
        });
        await client.SetAsync("k", "1");
        WriteOrder.WriteCall earlier = client.BeginWrite(Bytes(""), new[] { Bytes("k") }, writes: true);
        earlier.Settle(wrote: true);
        await (later switch
        {
            "incr" => client.IncrAsync("k", 1),
            "replaceIfPresent" => client.ReplaceIfPresentAsync("k", "2"),
            "deleteIfMatches" => client.DeleteIfMatchesAsync("k", (await client.GetWithTokenAsync("k"))!.Value.Token),
            "getAndTouch" => client.GetAndTouchAsync("k", 0),
            "getManyAndTouch" => client.GetManyAndTouchAsync(new[] { "k" }, 0),
            "touchMany" => client.TouchManyAsync(new[] { "k" }, 0),
            "a refused putIfAbsent" => (Task)client.PutIfAbsentAsync("k", "2"),
            _ => throw new ArgumentOutOfRangeException(nameof(later)),
        });
        client.Close();
        Assert.Equal(new[] { sent, sent }, new[] { "n1", "n2" }.Select(node => earlier.LegTo(node)!()));
    }

    [Fact]
    public void AFollowUpOvertakesOlderLegsToItsNode()
    {
        var order = new WriteOrder();
        byte[][] keys = { Bytes("k") };
        WriteOrder.WriteCall earlier = order.Begin(Bytes(""), keys, writes: true);
        earlier.Settle(wrote: true);
        WriteOrder.WriteCall later = order.Begin(Bytes(""), keys, writes: true);
        later.Settle(wrote: true);
        Assert.True(later.Admits("a", Bytes(""), keys));
        Assert.False(earlier.LegTo("a")!());
        Assert.True(earlier.LegTo("b")!());
    }
}
