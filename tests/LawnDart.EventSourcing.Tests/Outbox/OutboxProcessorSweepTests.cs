using System.Runtime.CompilerServices;
using LawnDart.EventSourcing.Outbox;
using LawnDart.Outbox;
using Microsoft.Extensions.Logging.Abstractions;

namespace LawnDart.EventSourcing.Tests.Outbox;

public class OutboxProcessorSweepTests
{
    [Fact]
    public async Task ProcessBatchAsync_PublishesOneBatch_AndDoesNotSweep()
    {
        var inner = new InMemoryOutboxWriter();
        var writer = new CountingWriter(inner);
        var publisher = new CountingPublisher();
        for (var i = 1; i <= 5; i++)
            await inner.WriteAsync(Message(i));

        var processor = new OutboxProcessor(
            writer,
            publisher,
            NullLogger<OutboxProcessor>.Instance,
            batchSize: 3,
            sentRetention: TimeSpan.FromDays(7));
        await ProcessorBatch.Invoke(processor, CancellationToken.None);

        Assert.Equal(3, publisher.Count);
        Assert.Equal(0, writer.Deletes);
        Assert.Equal(2, (await inner.GetUnprocessedAsync(10)).Count);
    }

    [Fact]
    public async Task Sweep_RunsBesidePublishing_AndAFailedSweepDoesNotStopIt()
    {
        var writer = new FlakyWriter();
        await writer.Inner.WriteAsync(Message(1));
        var publisher = new CountingPublisher();
        var processor = new OutboxProcessor(
            writer,
            [publisher],
            NullLogger<OutboxProcessor>.Instance,
            lifetime: null,
            pollingInterval: TimeSpan.FromMilliseconds(20),
            batchSize: 10,
            maxAttempts: 3,
            sentRetention: TimeSpan.FromMinutes(1),
            retentionFirstDelay: TimeSpan.FromMilliseconds(20),
            retentionInterval: TimeSpan.FromMilliseconds(20),
            retentionBatchPause: TimeSpan.Zero);

        await processor.StartAsync(CancellationToken.None);
        try
        {
            var published = await WaitAsync(() => publisher.Count >= 1);
            var swept = await WaitAsync(() => writer.Deletes >= 1);
            Assert.True(published);
            Assert.True(swept);
            Assert.True(writer.Failures >= 1);
        }
        finally
        {
            await processor.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Shutdown_StopsTheSweep()
    {
        var writer = new BlockingWriter();
        var processor = new OutboxProcessor(
            writer,
            [new CountingPublisher()],
            NullLogger<OutboxProcessor>.Instance,
            lifetime: null,
            pollingInterval: TimeSpan.FromHours(1),
            sentRetention: TimeSpan.FromMinutes(1),
            retentionFirstDelay: TimeSpan.FromMilliseconds(10),
            retentionInterval: TimeSpan.FromHours(1));

        await processor.StartAsync(CancellationToken.None);
        var entered = await Task.WhenAny(writer.Entered.Task, Task.Delay(TimeSpan.FromSeconds(2)));
        Assert.Same(writer.Entered.Task, entered);
        await processor.StopAsync(CancellationToken.None);
        Assert.True(processor.ExecuteTask!.IsCompleted);
        Assert.True(writer.SawCancellation);
    }

    [Fact]
    public async Task InfiniteRetention_DoesNotStartTheSweep()
    {
        var writer = new CountingWriter(new InMemoryOutboxWriter(sentRetention: Timeout.InfiniteTimeSpan));
        var processor = new OutboxProcessor(
            writer,
            [new CountingPublisher()],
            NullLogger<OutboxProcessor>.Instance,
            lifetime: null,
            pollingInterval: TimeSpan.FromHours(1),
            sentRetention: Timeout.InfiniteTimeSpan,
            retentionFirstDelay: TimeSpan.Zero);

        await processor.StartAsync(CancellationToken.None);
        try
        {
            await Task.Delay(50);
            Assert.Equal(0, writer.Deletes);
        }
        finally
        {
            await processor.StopAsync(CancellationToken.None);
        }
    }

    private static async Task<bool> WaitAsync(Func<bool> ready)
    {
        var until = DateTime.UtcNow + TimeSpan.FromSeconds(3);
        while (DateTime.UtcNow < until)
        {
            if (ready())
                return true;
            await Task.Delay(20);
        }

        return ready();
    }

    private static OutboxMessage Message(long position)
        => new()
        {
            Id = Guid.NewGuid(),
            EventType = "TestEvent",
            Payload = "{}"u8.ToArray(),
            Metadata = "{}",
            CreatedAt = DateTime.UtcNow,
            StreamId = "stream",
            SequencePosition = position
        };

    private sealed class CountingPublisher : IOutboxPublisher
    {
        public int Count;

        public Task PublishAsync(OutboxMessage message, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref Count);
            return Task.CompletedTask;
        }
    }

    private sealed class CountingWriter(InMemoryOutboxWriter inner) : IOutboxWriter
    {
        public int Deletes;

        public Task<int> DeleteSentAsync(int batchSize, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref Deletes);
            return Task.FromResult(0);
        }

        public Task WriteAsync(OutboxMessage message, CancellationToken cancellationToken = default)
            => inner.WriteAsync(message, cancellationToken);

        public Task WriteBatchAsync(IEnumerable<OutboxMessage> messages, CancellationToken cancellationToken = default)
            => inner.WriteBatchAsync(messages, cancellationToken);

        public Task<IReadOnlyList<OutboxMessage>> GetUnprocessedAsync(int batchSize, CancellationToken cancellationToken = default)
            => inner.GetUnprocessedAsync(batchSize, cancellationToken);

        public Task<IReadOnlyList<OutboxMessage>> GetDeadLetteredAsync(int batchSize, CancellationToken cancellationToken = default)
            => inner.GetDeadLetteredAsync(batchSize, cancellationToken);

        public Task MarkAsProcessedAsync(long sequencePosition, CancellationToken cancellationToken = default)
            => inner.MarkAsProcessedAsync(sequencePosition, cancellationToken);

        public Task RecordFailureAsync(long sequencePosition, string error, long publishedTo = 0, CancellationToken cancellationToken = default)
            => inner.RecordFailureAsync(sequencePosition, error, publishedTo, cancellationToken);

        public Task MarkAsDeadLetteredAsync(long sequencePosition, CancellationToken cancellationToken = default)
            => inner.MarkAsDeadLetteredAsync(sequencePosition, cancellationToken);

        public Task<bool> ResetDeadLetteredAsync(long sequencePosition, CancellationToken cancellationToken = default)
            => inner.ResetDeadLetteredAsync(sequencePosition, cancellationToken);

        public Task<int> ResetAllDeadLetteredAsync(CancellationToken cancellationToken = default)
            => inner.ResetAllDeadLetteredAsync(cancellationToken);

        public Task InitializeSchemaAsync(CancellationToken cancellationToken = default)
            => inner.InitializeSchemaAsync(cancellationToken);

        public Task<LawnDart.SchemaCheckResult> VerifySchemaAsync(CancellationToken cancellationToken = default)
            => inner.VerifySchemaAsync(cancellationToken);
    }

    private sealed class FlakyWriter : IOutboxWriter
    {
        public readonly InMemoryOutboxWriter Inner = new(claimLease: TimeSpan.Zero);
        public int Deletes;
        public int Failures;

        public Task<int> DeleteSentAsync(int batchSize, CancellationToken cancellationToken = default)
        {
            var n = Interlocked.Increment(ref Deletes);
            if (n == 1)
            {
                Interlocked.Increment(ref Failures);
                throw new InvalidOperationException("sweep failed");
            }

            return Task.FromResult(0);
        }

        public Task WriteAsync(OutboxMessage message, CancellationToken cancellationToken = default)
            => Inner.WriteAsync(message, cancellationToken);
        public Task WriteBatchAsync(IEnumerable<OutboxMessage> messages, CancellationToken cancellationToken = default)
            => Inner.WriteBatchAsync(messages, cancellationToken);
        public Task<IReadOnlyList<OutboxMessage>> GetUnprocessedAsync(int batchSize, CancellationToken cancellationToken = default)
            => Inner.GetUnprocessedAsync(batchSize, cancellationToken);
        public Task<IReadOnlyList<OutboxMessage>> GetDeadLetteredAsync(int batchSize, CancellationToken cancellationToken = default)
            => Inner.GetDeadLetteredAsync(batchSize, cancellationToken);
        public Task MarkAsProcessedAsync(long sequencePosition, CancellationToken cancellationToken = default)
            => Inner.MarkAsProcessedAsync(sequencePosition, cancellationToken);
        public Task RecordFailureAsync(long sequencePosition, string error, long publishedTo = 0, CancellationToken cancellationToken = default)
            => Inner.RecordFailureAsync(sequencePosition, error, publishedTo, cancellationToken);
        public Task MarkAsDeadLetteredAsync(long sequencePosition, CancellationToken cancellationToken = default)
            => Inner.MarkAsDeadLetteredAsync(sequencePosition, cancellationToken);
        public Task<bool> ResetDeadLetteredAsync(long sequencePosition, CancellationToken cancellationToken = default)
            => Inner.ResetDeadLetteredAsync(sequencePosition, cancellationToken);
        public Task<int> ResetAllDeadLetteredAsync(CancellationToken cancellationToken = default)
            => Inner.ResetAllDeadLetteredAsync(cancellationToken);
        public Task InitializeSchemaAsync(CancellationToken cancellationToken = default)
            => Inner.InitializeSchemaAsync(cancellationToken);
        public Task<LawnDart.SchemaCheckResult> VerifySchemaAsync(CancellationToken cancellationToken = default)
            => Inner.VerifySchemaAsync(cancellationToken);
    }

    private sealed class BlockingWriter : IOutboxWriter
    {
        public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public bool SawCancellation;

        public async Task<int> DeleteSentAsync(int batchSize, CancellationToken cancellationToken = default)
        {
            Entered.TrySetResult();
            try
            {
                await Task.Delay(Timeout.Infinite, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                SawCancellation = true;
            }

            return 0;
        }

        public Task WriteAsync(OutboxMessage message, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task WriteBatchAsync(IEnumerable<OutboxMessage> messages, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<OutboxMessage>> GetUnprocessedAsync(int batchSize, CancellationToken cancellationToken = default)
            => Task.FromResult<IReadOnlyList<OutboxMessage>>([]);
        public Task<IReadOnlyList<OutboxMessage>> GetDeadLetteredAsync(int batchSize, CancellationToken cancellationToken = default)
            => Task.FromResult<IReadOnlyList<OutboxMessage>>([]);
        public Task MarkAsProcessedAsync(long sequencePosition, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task RecordFailureAsync(long sequencePosition, string error, long publishedTo = 0, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task MarkAsDeadLetteredAsync(long sequencePosition, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<bool> ResetDeadLetteredAsync(long sequencePosition, CancellationToken cancellationToken = default) => Task.FromResult(false);
        public Task<int> ResetAllDeadLetteredAsync(CancellationToken cancellationToken = default) => Task.FromResult(0);
        public Task InitializeSchemaAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<LawnDart.SchemaCheckResult> VerifySchemaAsync(CancellationToken cancellationToken = default)
            => Task.FromResult(LawnDart.SchemaCheckResult.Match());
    }
}

/// <summary>
/// Calls <see cref="OutboxProcessor.ProcessBatchAsync"/> the way the benchmark harness does.
/// </summary>
internal static class ProcessorBatch
{
    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "ProcessBatchAsync")]
    internal static extern Task Invoke(OutboxProcessor processor, CancellationToken cancellationToken);
}
