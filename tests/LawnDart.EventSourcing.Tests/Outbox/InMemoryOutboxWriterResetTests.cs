using LawnDart.EventSourcing;
using LawnDart.EventSourcing.Outbox;
using LawnDart.Outbox;

namespace LawnDart.EventSourcing.Tests.Outbox;

public class InMemoryOutboxWriterResetTests
{
    [Fact]
    public async Task ResetDeadLettered_ClearsDeadLetter_KeepsLastError_AndZeroesAttempts()
    {
        var writer = new InMemoryOutboxWriter();
        var message = NewMessage();
        await writer.WriteAsync(message);
        await writer.RecordFailureAsync(message.SequencePosition, "broker down");
        await writer.MarkAsDeadLetteredAsync(message.SequencePosition);

        var before = Assert.Single(await writer.GetDeadLetteredAsync(10));
        Assert.NotNull(before.LastAttemptAt);

        Assert.True(await writer.ResetDeadLetteredAsync(message.SequencePosition));

        var queued = Assert.Single(await writer.GetUnprocessedAsync(10));
        Assert.Equal(message.Id, queued.Id);
        Assert.Equal(0, queued.Attempts);
        Assert.Null(queued.DeadLetteredAt);
        Assert.Null(queued.ProcessedAt);
        Assert.Equal("broker down", queued.LastError);
        Assert.Equal(before.LastAttemptAt, queued.LastAttemptAt);
        Assert.Empty(await writer.GetDeadLetteredAsync(10));
    }

    [Fact]
    public async Task ResetDeadLettered_UnknownId_ReturnsFalse()
    {
        var writer = new InMemoryOutboxWriter();
        Assert.False(await writer.ResetDeadLetteredAsync(-1));
        Assert.Equal(0, await writer.ResetAllDeadLetteredAsync());
    }

    [Fact]
    public async Task ResetDeadLettered_NeverDeadLettered_ReturnsFalse_AndLeavesAttempts()
    {
        var writer = new InMemoryOutboxWriter();
        var message = NewMessage();
        await writer.WriteAsync(message);
        await writer.RecordFailureAsync(message.SequencePosition, "once");

        Assert.False(await writer.ResetDeadLetteredAsync(message.SequencePosition));

        var queued = Assert.Single(await writer.GetUnprocessedAsync(10));
        Assert.Equal(1, queued.Attempts);
        Assert.Equal("once", queued.LastError);
        Assert.Null(queued.DeadLetteredAt);
    }

    [Fact]
    public async Task ResetDeadLettered_AlreadyProcessed_ReturnsFalse()
    {
        var writer = new InMemoryOutboxWriter();
        var message = NewMessage(attempts: 4);
        await writer.WriteAsync(message);
        await writer.MarkAsDeadLetteredAsync(message.SequencePosition);
        await writer.MarkAsProcessedAsync(message.SequencePosition);

        Assert.False(await writer.ResetDeadLetteredAsync(message.SequencePosition));

        Assert.Empty(await writer.GetUnprocessedAsync(10));
        var dead = Assert.Single(await writer.GetDeadLetteredAsync(10));
        Assert.Equal(4, dead.Attempts);
        Assert.NotNull(dead.DeadLetteredAt);
        Assert.NotNull(dead.ProcessedAt);
    }

    [Fact]
    public async Task ResetDeadLettered_SecondCall_ReturnsFalse()
    {
        var writer = new InMemoryOutboxWriter();
        var message = NewMessage(attempts: 3);
        await writer.WriteAsync(message);
        await writer.MarkAsDeadLetteredAsync(message.SequencePosition);

        Assert.True(await writer.ResetDeadLetteredAsync(message.SequencePosition));
        Assert.False(await writer.ResetDeadLetteredAsync(message.SequencePosition));

        var queued = Assert.Single(await writer.GetUnprocessedAsync(10));
        Assert.Equal(0, queued.Attempts);
    }

    [Fact]
    public async Task ResetAll_ResetsOnlyDeadLetteredUnprocessedRows()
    {
        var writer = new InMemoryOutboxWriter();
        var deadA = NewMessage(sequence: 1, attempts: 5);
        var deadB = NewMessage(sequence: 2, attempts: 8);
        var live = NewMessage(sequence: 3, attempts: 2);
        var processed = NewMessage(sequence: 4, attempts: 1);
        await writer.WriteAsync(deadA);
        await writer.WriteAsync(deadB);
        await writer.WriteAsync(live);
        await writer.WriteAsync(processed);
        await writer.MarkAsDeadLetteredAsync(deadA.SequencePosition);
        await writer.MarkAsDeadLetteredAsync(deadB.SequencePosition);
        await writer.MarkAsProcessedAsync(processed.SequencePosition);

        Assert.Equal(2, await writer.ResetAllDeadLetteredAsync());
        Assert.Equal(0, await writer.ResetAllDeadLetteredAsync());

        var queued = await writer.GetUnprocessedAsync(10);
        Assert.Equal(3, queued.Count);
        Assert.Equal(0, queued.Single(m => m.Id == deadA.Id).Attempts);
        Assert.Equal(0, queued.Single(m => m.Id == deadB.Id).Attempts);
        Assert.Null(queued.Single(m => m.Id == deadA.Id).DeadLetteredAt);
        Assert.Equal(2, queued.Single(m => m.Id == live.Id).Attempts);
        Assert.Empty(await writer.GetDeadLetteredAsync(10));
    }

    [Fact]
    public async Task Reset_HonorsCancellation()
    {
        var writer = new InMemoryOutboxWriter();
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAsync<OperationCanceledException>(
            () => writer.ResetDeadLetteredAsync(-1, cts.Token));
        await Assert.ThrowsAsync<OperationCanceledException>(
            () => writer.ResetAllDeadLetteredAsync(cts.Token));
    }

    [Fact]
    public async Task GetUnprocessed_HonorsClaimLease()
    {
        Assert.Equal(TimeSpan.FromSeconds(30), new EventSourcingOptions().OutboxClaimLease);

        var held = new InMemoryOutboxWriter(TimeSpan.FromHours(1));
        var heldMessage = NewMessage();
        await held.WriteAsync(heldMessage);
        Assert.Equal(heldMessage.Id, Assert.Single(await held.GetUnprocessedAsync(10)).Id);
        Assert.Empty(await held.GetUnprocessedAsync(10));

        var open = new InMemoryOutboxWriter(TimeSpan.Zero);
        var openMessage = NewMessage();
        await open.WriteAsync(openMessage);
        Assert.Equal(openMessage.Id, Assert.Single(await open.GetUnprocessedAsync(10)).Id);
        Assert.Equal(openMessage.Id, Assert.Single(await open.GetUnprocessedAsync(10)).Id);
    }

    [Fact]
    public async Task GetUnprocessed_And_GetDeadLettered_ReturnCopies()
    {
        var writer = new InMemoryOutboxWriter(TimeSpan.Zero);
        var message = NewMessage();
        await writer.WriteAsync(message);
        message.Attempts = 99;

        var firstRead = Assert.Single(await writer.GetUnprocessedAsync(10));
        Assert.Equal(0, firstRead.Attempts);
        await writer.RecordFailureAsync(message.SequencePosition, "boom");
        Assert.Equal(0, firstRead.Attempts);

        var secondRead = Assert.Single(await writer.GetUnprocessedAsync(10));
        Assert.Equal(1, secondRead.Attempts);

        await writer.MarkAsDeadLetteredAsync(message.SequencePosition);
        var deadRead = Assert.Single(await writer.GetDeadLetteredAsync(10));
        deadRead.Attempts = 50;
        var deadAgain = Assert.Single(await writer.GetDeadLetteredAsync(10));
        Assert.Equal(1, deadAgain.Attempts);
    }

    private static OutboxMessage NewMessage(long sequence = 1, int attempts = 0)
        => new()
        {
            Id = Guid.NewGuid(),
            EventType = "TestEvent",
            Payload = "{}"u8.ToArray(),
            Metadata = "{}",
            CreatedAt = DateTime.UtcNow,
            StreamId = "stream1",
            SequencePosition = sequence,
            Attempts = attempts
        };
}
