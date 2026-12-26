using System.Text;
using Xunit;

namespace Nanocached.Tests;

[Collection(DialSettings.CollectionName)]
public class TolerantConnectTests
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

    private static async Task AssertServesAroundTheDeadMember(NanocachedClient client, MockNode healthy)
    {
        string healthyKey = KeyWithPrimary(Replica);
        await client.SetAsync(healthyKey, "v");
        Assert.Equal("v", await client.GetAsync(healthyKey));

        string deadKey = KeyWithPrimary(Primary);
        healthy.Store[MockNode.KeyOf(Encoding.UTF8.GetBytes(deadKey))] = Encoding.UTF8.GetBytes("copy");
        Assert.Equal("copy", await client.GetAsync(deadKey));
        Assert.Equal("copy", (await client.GetManyAsync(new[] { deadKey }))[deadKey]);
    }

    [Fact]
    public async Task ConnectToleratesAListedNodeThatRejectsTheSecret()
    {
        using var rejecting = new MockNode(requiredSecret: "another");
        using var healthy = new MockNode(requiredSecret: "secret");
        using MockDiscovery discovery = Listing(rejecting.Address, healthy.Address);

        using NanocachedClient client = await NanocachedClient.ConnectAsync(Seed(discovery, "secret"));

        await AssertServesAroundTheDeadMember(client, healthy);
        await Assert.ThrowsAsync<AuthenticationFailedException>(
            () => client.SetAsync(KeyWithPrimary(Primary), "v"));
    }

    [Fact]
    public async Task ConnectToleratesAListedAddressThatIsABusyDiscoveryServer()
    {
        using var busy = new MockDiscovery(Array.Empty<(string, string)>()) { WarmingUp = true };
        using var healthy = new MockNode();
        using MockDiscovery discovery = Listing($"127.0.0.1:{busy.Port}", healthy.Address);

        using NanocachedClient client = await NanocachedClient.ConnectAsync(Seed(discovery));

        await AssertServesAroundTheDeadMember(client, healthy);
        Assert.Equal(1, busy.ConnectionCount);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("N x 1\n")]
    public async Task AWriteToAnAddressThatBecameADiscoveryServerIsRoutedAgainAfterARefresh(string? listResponse)
    {
        using var reused = new MockDiscovery(Array.Empty<(string, string)>())
        {
            WarmingUp = listResponse is null,
            RawListResponse = listResponse,
        };
        using var healthy = new MockNode();
        using MockDiscovery discovery = Listing($"127.0.0.1:{reused.Port}", healthy.Address);
        using NanocachedClient client = await NanocachedClient.ConnectAsync(Seed(discovery));
        discovery.SetNodes(new[] { (Replica, healthy.Address) });
        string key = KeyWithPrimary(Primary);

        await client.SetAsync(key, "v");

        Assert.Equal("v", await client.GetAsync(key));
    }

    [Fact]
    public async Task ConnectReportsARejectedSecretWhenEveryListedNodeRejectsIt()
    {
        using var first = new MockNode(requiredSecret: "another");
        using var second = new MockNode(requiredSecret: "another");
        using MockDiscovery discovery = Listing(first.Address, second.Address);

        await Assert.ThrowsAsync<AuthenticationFailedException>(
            () => NanocachedClient.ConnectAsync(Seed(discovery, "secret")));
    }

    [Fact]
    public async Task ConnectStillFailsOnAMalformedListedAddress()
    {
        using var healthy = new MockNode();
        using MockDiscovery discovery = Listing("no-port", healthy.Address);

        NanocachedException error = await Assert.ThrowsAsync<NanocachedException>(
            () => NanocachedClient.ConnectAsync(Seed(discovery)));
        Assert.Contains("no-port", error.Message);
    }
}
