using System.Text;
using Xunit;

namespace Nanocached.Tests;

[Collection(DialSettings.CollectionName)]
public class RefusingPrimaryReadTests
{
    private static readonly string[] Names =
        ["5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6", "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47"];
    private const string Key = "k";

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AGetReadsTheReplicaWhenThePrimaryStillRefusesAfterTheRefresh(bool hedged)
    {
        using Scene scene = await Scene.StartAsync(hedged);
        Refuse(scene.Primary, 2);
        int fetches = scene.Discovery.ConnectionCount;

        Assert.Equal("v", await scene.Client.GetAsync(Key));

        Assert.Equal(1, scene.Discovery.ConnectionCount - fetches);
        Assert.Equal((2, 1), (scene.Primary.GetCount, scene.Replica.GetCount));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AGetFailsAsWrongNodeWhenEveryOwnerRefuses(bool hedged)
    {
        using Scene scene = await Scene.StartAsync(hedged);
        Refuse(scene.Primary, 2);
        Refuse(scene.Replica, 1);

        await Assert.ThrowsAsync<WrongNodeException>(() => scene.Client.GetAsync(Key));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AGetFailsAsWrongNodeWhenTheReplicaIsUnreachable(bool hedged)
    {
        using Scene scene = await Scene.StartAsync(hedged);
        Refuse(scene.Primary, 2);
        scene.Replica.Dispose();

        await Assert.ThrowsAsync<WrongNodeException>(() => scene.Client.GetAsync(Key));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AReadEndedByCloseFailsAsClosedAfterThePrimaryRefused(bool batched)
    {
        using Scene scene = await Scene.StartAsync(hedged: false);
        Refuse(scene.Primary, 2);
        scene.Replica.DelayGets(2000);
        Task read = batched ? scene.Client.GetManyAsync([Key]) : scene.Client.GetAsync(Key);
        for (int i = 0; scene.Replica.GetCount + scene.Replica.MultiGetRequestCount == 0; i++)
        {
            Assert.True(i < 5000, "the replica was never asked");
            await Task.Delay(1);
        }

        scene.Client.Close();

        await Assert.ThrowsAsync<AlreadyClosedException>(() => read);
    }

    [Fact]
    public async Task GetManyReadsTheReplicaWhenThePrimaryStillRefusesAfterTheRefresh()
    {
        using Scene scene = await Scene.StartAsync(hedged: false);
        string other = Enumerable.Range(0, 99).Select(i => $"{i}").First(key => OwnersOf(key)[0] != OwnersOf(Key)[0]);
        await scene.Client.SetAsync(other, "o");
        Refuse(scene.Primary, 2);

        Assert.Equal(
            new Dictionary<string, string> { [Key] = "v", [other] = "o" },
            await scene.Client.GetManyAsync([Key, other]));
    }

    [Fact]
    public async Task GetManyFailsAsWrongNodeWhenEveryOwnerRefuses()
    {
        using Scene scene = await Scene.StartAsync(hedged: false);
        Refuse(scene.Primary, 2);
        Refuse(scene.Replica, 1);

        await AssertGetManyIsRefused(scene.Client);
    }

    [Fact]
    public async Task GetManyFailsAsWrongNodeWhenTheReplicaIsUnreachable()
    {
        using Scene scene = await Scene.StartAsync(hedged: false);
        Refuse(scene.Primary, 2);
        scene.Replica.Dispose();

        await AssertGetManyIsRefused(scene.Client);
    }

    private static async Task AssertGetManyIsRefused(NanocachedClient client)
    {
        var refusal = await Assert.ThrowsAsync<PartialWrongNodeException<Dictionary<string, string>>>(
            () => client.GetManyAsync([Key]));
        Assert.Empty(refusal.PartialValues);
    }

    private static void Refuse(MockNode node, int times)
    {
        for (int i = 0; i < times; i++) node.AnswerWrongNodeOnce();
    }

    private static IReadOnlyList<string> OwnersOf(string key) =>
        new HashRing(Names).Owners(Encoding.UTF8.GetBytes(key), 2);

    private sealed record Scene(NanocachedClient Client, MockDiscovery Discovery, MockNode Primary, MockNode Replica)
        : IDisposable
    {
        public static async Task<Scene> StartAsync(bool hedged)
        {
            Dictionary<string, MockNode> nodes = Names.ToDictionary(name => name, _ => new MockNode());
            var discovery = new MockDiscovery(nodes.Select(pair => (pair.Key, pair.Value.Address)).ToList(), 2);
            NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
            {
                Addresses = { ("127.0.0.1", discovery.Port) },
                ReadHedgeAfter = hedged ? TimeSpan.FromSeconds(10) : null,
            });
            await client.SetAsync(Key, "v");
            await Task.Delay(300);
            IReadOnlyList<string> owners = OwnersOf(Key);
            return new Scene(client, discovery, nodes[owners[0]], nodes[owners[1]]);
        }

        public void Dispose()
        {
            Client.Dispose();
            Discovery.Dispose();
            Primary.Dispose();
            Replica.Dispose();
        }
    }
}
