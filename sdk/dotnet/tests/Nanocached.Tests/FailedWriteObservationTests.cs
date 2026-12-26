using System.Text;
using Xunit;

namespace Nanocached.Tests;

[Collection(DialSettings.CollectionName)]
public class FailedWriteObservationTests
{
    [Fact]
    public async Task AFailedWriteRaisesNoUnobservedException()
    {
        const int attempts = 100;
        int unobserved = 0;
        void Count(object? _, UnobservedTaskExceptionEventArgs args)
        {
            if (!args.Exception.InnerExceptions.OfType<ConnectionLostException>().Any()) return;
            Interlocked.Increment(ref unobserved);
            args.SetObserved();
        }

        TaskScheduler.UnobservedTaskException += Count;
        try
        {
            for (int i = 0; i < attempts; i++)
            {
                var connection = new Connection(new UnwritableStream());
                await Assert.ThrowsAsync<ConnectionLostException>(
                    () => connection.GetAsync(Encoding.UTF8.GetBytes("k")));
            }
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= Count;
        }
        Assert.Equal(0, unobserved);
    }

    private sealed class UnwritableStream : MemoryStream
    {
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            new(new TaskCompletionSource<int>().Task);

        public override ValueTask WriteAsync(
            ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default) =>
            ValueTask.FromException(new IOException("broken pipe"));
    }
}
