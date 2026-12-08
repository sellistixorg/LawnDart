using LawnDart.EventSourcing.Outbox;
using LawnDart.Outbox;

namespace LawnDart.EventSourcing.Tests.Outbox;

public class InMemoryOutboxPositionTests
{
    [Fact]
    public async Task SameId_OnTwoPositions_AreIndependent()
    {
        var writer = new InMemoryOutboxWriter(claimLease: TimeSpan.Zero);
        var id = Guid.NewGuid();
        await writer.WriteAsync(Message(id, 1));
        await writer.WriteAsync(Message(id, 2));

        await writer.MarkAsProcessedAsync(1);
        var left = writer.Snapshot().Single(row => row.SequencePosition == 2);
        Assert.Null(left.ProcessedAt);
        Assert.Equal(id, left.Id);
        Assert.Equal(2, Assert.Single(await writer.GetUnprocessedAsync(10)).SequencePosition);
    }

    [Fact]
    public async Task RepeatedPosition_IsRejected()
    {
        var writer = new InMemoryOutboxWriter();
        await writer.WriteAsync(Message(Guid.NewGuid(), 4));
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => writer.WriteAsync(Message(Guid.NewGuid(), 4)));
        Assert.Contains("position 4", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ZeroRetention_DeletesOnMark_AndSweepHonorsTheWindow()
    {
        var zero = new InMemoryOutboxWriter(sentRetention: TimeSpan.Zero);
        await zero.WriteAsync(Message(Guid.NewGuid(), 1));
        await zero.MarkAsProcessedAsync(1);
        Assert.Empty(zero.Snapshot());

        await zero.WriteAsync(Message(Guid.NewGuid(), 9));
        await zero.MarkAsDeadLetteredAsync(9);
        await zero.MarkAsProcessedAsync(9);
        var dead = Assert.Single(zero.Snapshot());
        Assert.Equal(9, dead.SequencePosition);
        Assert.NotNull(dead.DeadLetteredAt);
        Assert.Null(dead.ProcessedAt);

        var sweep = new InMemoryOutboxWriter(sentRetention: TimeSpan.FromMinutes(5));
        await sweep.WriteAsync(Message(Guid.NewGuid(), 1));
        await sweep.WriteAsync(Message(Guid.NewGuid(), 2));
        await sweep.MarkAsProcessedAsync(1);
        await sweep.MarkAsProcessedAsync(2);
        sweep.AgeSentRow(1, TimeSpan.FromMinutes(10));
        Assert.Equal(1, await sweep.DeleteSentAsync(10));
        Assert.Equal(2, Assert.Single(sweep.Snapshot()).SequencePosition);

        var forever = new InMemoryOutboxWriter(sentRetention: Timeout.InfiniteTimeSpan);
        await forever.WriteAsync(Message(Guid.NewGuid(), 1));
        await forever.MarkAsProcessedAsync(1);
        forever.AgeSentRow(1, TimeSpan.FromDays(30));
        Assert.Equal(0, await forever.DeleteSentAsync(10));
        Assert.Single(forever.Snapshot());
    }

    [Fact]
    public async Task Claims_AreKeyedByPosition()
    {
        var writer = new InMemoryOutboxWriter(claimLease: TimeSpan.FromHours(1));
        var id = Guid.NewGuid();
        await writer.WriteAsync(Message(id, 1));
        await writer.WriteAsync(Message(id, 2));
        Assert.Equal(1, Assert.Single(await writer.GetUnprocessedAsync(1)).SequencePosition);
        Assert.Equal(2, Assert.Single(await writer.GetUnprocessedAsync(1)).SequencePosition);
        await writer.RecordFailureAsync(1, "boom");
        Assert.Equal(1, Assert.Single(await writer.GetUnprocessedAsync(10)).SequencePosition);
    }

    private static OutboxMessage Message(Guid id, long position)
        => new()
        {
            Id = id,
            EventType = "TestEvent",
            Payload = "{}"u8.ToArray(),
            Metadata = "{}",
            CreatedAt = DateTime.UtcNow,
            StreamId = "stream",
            SequencePosition = position
        };
}
