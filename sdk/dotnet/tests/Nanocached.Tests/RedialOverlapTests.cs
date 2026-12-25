using System.Reflection;
using System.Text;
using Xunit;

namespace Nanocached.Tests;

[Collection(DialSettings.CollectionName)]
public class RedialOverlapTests
{
    private const string Flapping = "n-one";
    private const string Steady = "n-two";

    private static async Task WaitForAsync(Func<bool> condition, string what)
    {
        for (int i = 0; i < 1000; i++)
        {
            if (condition()) return;
            await Task.Delay(5);
        }
        Assert.Fail("timed out waiting for " + what);
    }

    private static Task RefreshAsync(NanocachedClient client) =>
        (Task)typeof(NanocachedClient)
            .GetMethod("MaybeRefreshAsync", BindingFlags.NonPublic | BindingFlags.Instance)!
            .Invoke(client, new object[] { true })!;

    [Fact]
    public async Task CloseLeavesNoConnectionWhenANodeLeftAndReturnedDuringARedial()
    {
        using var node = new MockNode();
        using var other = new MockNode();
        var both = new List<(string, string)> { (Flapping, node.Address), (Steady, other.Address) };
        using var discovery = new MockDiscovery(both, 1);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(
            new() { Addresses = { ("127.0.0.1", discovery.Port) } });
        var ring = new HashRing(new[] { Flapping, Steady });
        string key = "k";
        while (ring.Owners(Encoding.UTF8.GetBytes(key), 1)[0] != Flapping) key += "k";
        TimeSpan pastTheRefreshInterval = NanocachedClient.ForcedRefreshMinInterval + TimeSpan.FromMilliseconds(50);

        node.DelayAuth(2000);
        node.DropConnections();
        await WaitForAsync(() => node.OpenConnectionCount == 0, "the dropped connection to end");
        await Task.Delay(50);
        int dials = node.ConnectionCount;
        Task<string?> get = client.GetAsync(key);
        await WaitForAsync(() => node.ConnectionCount == dials + 1, "the redial");
        await Task.Delay(50);
        node.DelayAuth(0);
        discovery.SetNodes(both.GetRange(1, 1));
        await Task.Delay(pastTheRefreshInterval);
        await RefreshAsync(client);
        discovery.SetNodes(both);
        await Task.Delay(pastTheRefreshInterval);
        await RefreshAsync(client);
        Assert.Equal(dials + 2, node.ConnectionCount);
        Assert.False(get.IsCompleted);
        Assert.Null(await get.WaitAsync(TimeSpan.FromSeconds(5)));

        await WaitForAsync(() => node.OpenConnectionCount == 1, "one connection to stay open");
        client.Close();
        await WaitForAsync(() => node.OpenConnectionCount == 0, "every connection to close");
    }
}
