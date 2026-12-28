using System.Text;
using Xunit;

namespace Nanocached.Tests;

[Collection(DialSettings.CollectionName)]
public class GetManyDecompressionObservationTests
{
    private const string First = "5f8a9c2e-1b3d-4e6f-8a90-c1d2e3f4a5b6";
    private const string Second = "0d47b1a9-7e2c-4f58-9b31-6a8d0c9e2f47";

    private static string KeyOwnedBy(string name)
    {
        var ring = new HashRing(new[] { First, Second });
        for (int i = 0; ; i++)
        {
            string key = $"key-{i}";
            if (ring.Owners(Encoding.UTF8.GetBytes(key), 1)[0] == name) return key;
        }
    }

    [Fact]
    public async Task GetManyOverTwoOwnersWithUndecompressableValuesRaisesNoUnobservedException()
    {
        const int calls = 50;
        using var first = new MockNode();
        using var second = new MockNode();
        using var discovery = new MockDiscovery(new[] { (First, first.Address), (Second, second.Address) }, 1);
        string onFirst = KeyOwnedBy(First), onSecond = KeyOwnedBy(Second);
        byte[] storedWithoutCompression = Encoding.UTF8.GetBytes("plain");
        first.Store[MockNode.KeyOf(Encoding.UTF8.GetBytes(onFirst))] = storedWithoutCompression;
        second.Store[MockNode.KeyOf(Encoding.UTF8.GetBytes(onSecond))] = storedWithoutCompression;

        int unobserved = 0;
        void Count(object? _, UnobservedTaskExceptionEventArgs args)
        {
            if (!args.Exception.InnerExceptions.OfType<DecompressionException>().Any()) return;
            Interlocked.Increment(ref unobserved);
            args.SetObserved();
        }

        TaskScheduler.UnobservedTaskException += Count;
        try
        {
            await using NanocachedClient client = await NanocachedClient.ConnectAsync(new NanocachedClient.Options
            {
                Addresses = { ("127.0.0.1", discovery.Port) },
                Compress = true,
            });
            for (int i = 0; i < calls; i++)
            {
                await Assert.ThrowsAsync<DecompressionException>(
                    () => client.GetManyAsync(new[] { onFirst, onSecond }));
            }
            await Task.Delay(200);
            for (int i = 0; i < 3; i++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
            }
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= Count;
        }
        Assert.Equal(0, unobserved);
    }
}
