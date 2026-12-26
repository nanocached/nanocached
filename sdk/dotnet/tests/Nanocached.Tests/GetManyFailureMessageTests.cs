using System.Text;
using Xunit;

namespace Nanocached.Tests;

[Collection(DialSettings.CollectionName)]
public class GetManyFailureMessageTests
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
    public async Task GetManySaysThatNoOwnerCouldBeReached()
    {
        using var lost = new MockNode();
        using var healthy = new MockNode();
        using MockDiscovery discovery = Listing(lost.Address, healthy.Address, replication: 1);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(Seed(discovery));
        string reachable = KeyWithPrimary(Replica), unreachable = KeyWithPrimary(Primary);
        await client.SetAsync(reachable, "v");
        lost.Dispose();
        lost.DropConnections();

        var error = await Assert.ThrowsAsync<PartialConnectionLostException<Dictionary<string, string>>>(
            () => client.GetManyAsync(new[] { reachable, unreachable }));

        Assert.Equal(new Dictionary<string, string> { [reachable] = "v" }, error.PartialValues);
        Assert.Contains("could not reach any owner of 1 of 2 keys", error.Message);
    }
}
