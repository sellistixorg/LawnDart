using System.Text;
using LawnDart.EventSourcing.Outbox;
using LawnDart.EventStore;
using LawnDart.Metadata;
using LawnDart.Outbox;
using LawnDart.Publishing;
using Microsoft.Extensions.Logging.Abstractions;

namespace LawnDart.Backends.Contract.Tests;

public abstract class OutboxContractTests : BackendContractSuite
{
    protected OutboxContractTests(IFullContractBackend backend)
        : base(backend)
    {
    }

    [ContractFact]
    public async Task WriteAsync_AddsMessageToOutbox()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated());
        var message = NewMessage("stream1", 1);
        await writer.WriteAsync(message);
        var unprocessed = await writer.GetUnprocessedAsync(10);
        Assert.Equal(message.Id, Assert.Single(unprocessed).Id);
    }

    [ContractFact]
    public async Task WriteBatchAsync_AddsMultipleMessages()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated());
        var messages = new[] { NewMessage("stream1", 1), NewMessage("stream1", 2) };
        await writer.WriteBatchAsync(messages);
        Assert.Equal(2, (await writer.GetUnprocessedAsync(10)).Count);
    }

    [ContractFact]
    public async Task GetUnprocessedAsync_ReturnsOnlyUnprocessedMessages()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated());
        var keep = NewMessage("s", 1);
        var done = NewMessage("s", 2);
        await writer.WriteAsync(keep);
        await writer.WriteAsync(done);
        await writer.MarkAsProcessedAsync(done.SequencePosition);
        Assert.Equal(keep.Id, Assert.Single(await writer.GetUnprocessedAsync(10)).Id);
    }

    [ContractFact]
    public async Task GetUnprocessedAsync_RespectsOrderBySequencePosition()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated());
        await writer.WriteAsync(NewMessage("s", 3));
        await writer.WriteAsync(NewMessage("s", 1));
        await writer.WriteAsync(NewMessage("s", 2));
        var rows = await writer.GetUnprocessedAsync(10);
        Assert.Equal(3, rows.Count);
        Assert.Equal(1, rows[0].SequencePosition);
        Assert.Equal(2, rows[1].SequencePosition);
        Assert.Equal(3, rows[2].SequencePosition);
    }

    [ContractFact]
    public async Task GetUnprocessedAsync_RespectsBatchSize()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated());
        for (var i = 1; i <= 5; i++)
            await writer.WriteAsync(NewMessage("s", i));
        Assert.Equal(3, (await writer.GetUnprocessedAsync(3)).Count);
    }

    [ContractFact]
    public async Task GetUnprocessedAsync_HonorsClaimLease()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var held = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.FromHours(1)));
        var heldMessage = NewMessage("held", 1);
        await held.WriteAsync(heldMessage);
        Assert.Equal(heldMessage.Id, Assert.Single(await held.GetUnprocessedAsync(10)).Id);
        Assert.Empty(await held.GetUnprocessedAsync(10));

        var open = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.Zero));
        var openMessage = NewMessage("open", 1);
        await open.WriteAsync(openMessage);
        Assert.Equal(openMessage.Id, Assert.Single(await open.GetUnprocessedAsync(10)).Id);
        Assert.Equal(openMessage.Id, Assert.Single(await open.GetUnprocessedAsync(10)).Id);
    }

    [ContractFact]
    public async Task MarkAsProcessedAsync_SetsProcessedAt()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated());
        var message = NewMessage("s", 1);
        await writer.WriteAsync(message);
        await writer.MarkAsProcessedAsync(message.SequencePosition);
        Assert.Empty(await writer.GetUnprocessedAsync(10));
    }

    [ContractFact]
    public async Task RecordFailureAsync_IncrementsAttemptsAndSetsError()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.Zero));
        var message = NewMessage("s", 1);
        await writer.WriteAsync(message);
        await writer.RecordFailureAsync(message.SequencePosition, "boom");
        var row = Assert.Single(await writer.GetUnprocessedAsync(10));
        Assert.Equal(1, row.Attempts);
        Assert.Equal("boom", row.LastError);
        Assert.NotNull(row.LastAttemptAt);
    }

    [ContractFact]
    public async Task RecordFailureAsync_MultipleFailures_IncrementsAttempts()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.Zero));
        var message = NewMessage("s", 1);
        await writer.WriteAsync(message);
        await writer.RecordFailureAsync(message.SequencePosition, "one");
        await writer.RecordFailureAsync(message.SequencePosition, "two");
        await writer.RecordFailureAsync(message.SequencePosition, "three");
        var row = Assert.Single(await writer.GetUnprocessedAsync(10));
        Assert.Equal(3, row.Attempts);
        Assert.Equal("three", row.LastError);
    }

    [ContractFact]
    public async Task MarkAsDeadLetteredAsync_ExcludesFromUnprocessed_AndIsQueryable()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated());
        var live = NewMessage("s", 1);
        var poison = NewMessage("s", 2);
        await writer.WriteAsync(live);
        await writer.WriteAsync(poison);
        await writer.MarkAsDeadLetteredAsync(poison.SequencePosition);
        var unprocessed = await writer.GetUnprocessedAsync(10);
        Assert.Equal(live.Id, Assert.Single(unprocessed).Id);
        var dead = Assert.Single(await writer.GetDeadLetteredAsync(10));
        Assert.Equal(poison.Id, dead.Id);
        Assert.NotNull(dead.DeadLetteredAt);
        Assert.Null(dead.ProcessedAt);
    }

    [ContractFact]
    public async Task WriteAsync_PersistsSchemaVersionAndCodecId()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated());
        var message = NewMessage("s", 1, schemaVersion: 2, codecId: 2);
        await writer.WriteAsync(message);
        var row = Assert.Single(await writer.GetUnprocessedAsync(10));
        Assert.Equal(2, row.SchemaVersion);
        Assert.Equal(2, row.CodecId);
        Assert.Equal(message.EventType, row.EventType);
    }

    [ContractFact]
    public async Task ResetDeadLettered_ClearsDeadLetter_KeepsLastError_AndZeroesAttempts()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.Zero));
        var message = NewMessage("s", 1, attempts: 4);
        await writer.WriteAsync(message);
        await writer.RecordFailureAsync(message.SequencePosition, "broker down");
        await writer.MarkAsDeadLetteredAsync(message.SequencePosition);
        var before = Assert.Single(await writer.GetDeadLetteredAsync(10));
        Assert.True(await writer.ResetDeadLetteredAsync(message.SequencePosition));
        var row = Assert.Single(await writer.GetUnprocessedAsync(10));
        Assert.Equal(message.Id, row.Id);
        Assert.Equal(0, row.Attempts);
        Assert.Null(row.DeadLetteredAt);
        Assert.Null(row.ProcessedAt);
        Assert.Equal("broker down", row.LastError);
        Assert.Equal(before.LastAttemptAt, row.LastAttemptAt);
        Assert.Empty(await writer.GetDeadLetteredAsync(10));
    }

    [ContractFact]
    public async Task ResetDeadLettered_Unknown_NeverDeadLettered_AndProcessed_ReturnFalse()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.Zero));
        Assert.False(await writer.ResetDeadLetteredAsync(-1));
        var live = NewMessage("s", 1, attempts: 2);
        await writer.WriteAsync(live);
        await writer.RecordFailureAsync(live.SequencePosition, "once");
        Assert.False(await writer.ResetDeadLetteredAsync(live.SequencePosition));
        var stillLive = Assert.Single(await writer.GetUnprocessedAsync(10));
        Assert.Equal(3, stillLive.Attempts);
        Assert.Equal("once", stillLive.LastError);
        var processed = NewMessage("s", 2, attempts: 6);
        await writer.WriteAsync(processed);
        await writer.MarkAsDeadLetteredAsync(processed.SequencePosition);
        await writer.MarkAsProcessedAsync(processed.SequencePosition);
        Assert.False(await writer.ResetDeadLetteredAsync(processed.SequencePosition));
        Assert.DoesNotContain(await writer.GetUnprocessedAsync(10), m => m.Id == processed.Id);
        var stillDead = (await writer.GetDeadLetteredAsync(10)).Single(m => m.Id == processed.Id);
        Assert.Equal(6, stillDead.Attempts);
        Assert.NotNull(stillDead.ProcessedAt);
        Assert.NotNull(stillDead.DeadLetteredAt);
        Assert.False(await writer.ResetDeadLetteredAsync(live.SequencePosition));
    }

    [ContractFact]
    public async Task ResetDeadLettered_SecondCall_ReturnsFalse()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated());
        var message = NewMessage("s", 1);
        await writer.WriteAsync(message);
        await writer.MarkAsDeadLetteredAsync(message.SequencePosition);
        Assert.True(await writer.ResetDeadLetteredAsync(message.SequencePosition));
        Assert.False(await writer.ResetDeadLetteredAsync(message.SequencePosition));
        var queued = Assert.Single(await writer.GetUnprocessedAsync(10));
        Assert.Equal(0, queued.Attempts);
    }

    [ContractFact]
    public async Task ResetAll_ReturnsCount_AndSkipsLiveAndProcessedRows()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.Zero));
        var live = NewMessage("s", 1);
        await writer.WriteAsync(live);
        await writer.RecordFailureAsync(live.SequencePosition, "live");
        await writer.RecordFailureAsync(live.SequencePosition, "live-2");
        var processed = NewMessage("s", 2);
        await writer.WriteAsync(processed);
        await writer.MarkAsProcessedAsync(processed.SequencePosition);
        for (var i = 0; i < 3; i++)
        {
            var dead = NewMessage("s", 10 + i);
            await writer.WriteAsync(dead);
            await writer.MarkAsDeadLetteredAsync(dead.SequencePosition);
        }

        Assert.Equal(3, await writer.ResetAllDeadLetteredAsync());
        Assert.Equal(0, await writer.ResetAllDeadLetteredAsync());
        var queued = await writer.GetUnprocessedAsync(10);
        Assert.Equal(4, queued.Count);
        Assert.All(queued.Where(m => m.Id != live.Id), m => Assert.Equal(0, m.Attempts));
        Assert.Equal(2, queued.Single(m => m.Id == live.Id).Attempts);
        Assert.DoesNotContain(queued, m => m.Id == processed.Id);
        Assert.Empty(await writer.GetDeadLetteredAsync(10));
    }

    [ContractFact]
    public async Task Reset_ThenOutboxProcessor_PublishesAndMarksProcessed()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.Zero));
        var publisher = new RecordingPublisher { ShouldFail = true };
        var message = NewMessage("s", 1);
        await writer.WriteAsync(message);
        var processor = new BatchProcessor(writer, publisher, maxAttempts: 3);
        for (var i = 0; i < 6; i++)
        {
            await processor.ProcessBatchAsync();
            if ((await writer.GetDeadLetteredAsync(10)).Any(m => m.Id == message.Id))
                break;
        }

        Assert.Contains(await writer.GetDeadLetteredAsync(10), m => m.Id == message.Id);
        Assert.True(await writer.ResetDeadLetteredAsync(message.SequencePosition));
        publisher.ShouldFail = false;
        await processor.ProcessBatchAsync();
        Assert.Contains(publisher.Published, m => m.Id == message.Id);
        Assert.DoesNotContain(await writer.GetUnprocessedAsync(10), m => m.Id == message.Id);
        Assert.DoesNotContain(await writer.GetDeadLetteredAsync(10), m => m.Id == message.Id);
    }

    [ContractFact]
    public async Task RecordFailureAsync_AddsPublishedToBits_AndKeepsEarlierBits()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.Zero));
        var message = NewMessage("s", 1);
        await writer.WriteAsync(message);
        Assert.Equal(0, Assert.Single(await writer.GetUnprocessedAsync(10)).PublishedTo);

        await writer.RecordFailureAsync(message.SequencePosition, "second publisher down", publishedTo: 0b01);
        Assert.Equal(0b01, Assert.Single(await writer.GetUnprocessedAsync(10)).PublishedTo);

        await writer.RecordFailureAsync(message.SequencePosition, "third publisher down", publishedTo: 0b10);
        Assert.Equal(0b11, Assert.Single(await writer.GetUnprocessedAsync(10)).PublishedTo);

        await writer.RecordFailureAsync(message.SequencePosition, "no progress");
        var row = Assert.Single(await writer.GetUnprocessedAsync(10));
        Assert.Equal(0b11, row.PublishedTo);
        Assert.Equal(3, row.Attempts);
    }

    [ContractFact]
    public async Task RecordFailureAsync_KeepsTheHighestPublisherBit()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.Zero));
        var message = NewMessage("s", 1);
        await writer.WriteAsync(message);
        await writer.RecordFailureAsync(message.SequencePosition, "last publisher down", publishedTo: long.MaxValue);
        await writer.RecordFailureAsync(message.SequencePosition, "again", publishedTo: long.MinValue);
        Assert.Equal(-1L, Assert.Single(await writer.GetUnprocessedAsync(10)).PublishedTo);
    }

    [ContractFact]
    public async Task ResetDeadLettered_KeepsPublishedTo()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.Zero));
        var message = NewMessage("s", 1);
        await writer.WriteAsync(message);
        await writer.RecordFailureAsync(message.SequencePosition, "second publisher down", publishedTo: 0b01);
        await writer.MarkAsDeadLetteredAsync(message.SequencePosition);
        Assert.Equal(0b01, Assert.Single(await writer.GetDeadLetteredAsync(10)).PublishedTo);
        Assert.True(await writer.ResetDeadLetteredAsync(message.SequencePosition));
        Assert.Equal(0b01, Assert.Single(await writer.GetUnprocessedAsync(10)).PublishedTo);
    }

    [ContractFact]
    public async Task OutboxProcessor_TwoPublishers_RetryCallsOnlyThePublisherThatFailed()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.Zero));
        var first = new RecordingPublisher();
        var second = new RecordingPublisher { FailuresLeft = 2 };
        var message = NewMessage("s", 1);
        await writer.WriteAsync(message);
        var processor = new BatchProcessor(writer, [first, second], maxAttempts: 10);

        for (var i = 0; i < 3; i++)
            await processor.ProcessBatchAsync();

        Assert.Equal(message.Id, Assert.Single(first.Published).Id);
        Assert.Equal(message.Id, Assert.Single(second.Published).Id);
        Assert.Equal(3, second.Calls);
        Assert.Empty(await writer.GetUnprocessedAsync(10));
        Assert.Empty(await writer.GetDeadLetteredAsync(10));
    }

    [ContractFact]
    public async Task OutboxProcessor_TwoPublishers_DeadLetteredRowWasPublishedOnceToTheOther()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.Zero));
        var first = new RecordingPublisher();
        var second = new RecordingPublisher { ShouldFail = true };
        var message = NewMessage("s", 1);
        await writer.WriteAsync(message);
        var processor = new BatchProcessor(writer, [first, second], maxAttempts: 3);

        for (var i = 0; i < 5; i++)
        {
            await processor.ProcessBatchAsync();
            if ((await writer.GetDeadLetteredAsync(10)).Any(m => m.Id == message.Id))
                break;
        }

        var dead = Assert.Single(await writer.GetDeadLetteredAsync(10));
        Assert.Equal(message.Id, dead.Id);
        Assert.Equal(0b01, dead.PublishedTo);
        Assert.Equal(3, dead.Attempts);
        Assert.Single(first.Published);
        Assert.Equal(3, second.Calls);

        Assert.True(await writer.ResetDeadLetteredAsync(message.SequencePosition));
        second.ShouldFail = false;
        await processor.ProcessBatchAsync();
        Assert.Single(first.Published);
        Assert.Single(second.Published);
        Assert.Empty(await writer.GetUnprocessedAsync(10));
    }

    [ContractFact]
    public async Task OutboxProcessor_ParksAfterExactMaxAttempts()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        const int maxAttempts = 3;
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.Zero));
        var publisher = new RecordingPublisher { ShouldFail = true };
        var message = NewMessage("s", 1);
        await writer.WriteAsync(message);
        var processor = new BatchProcessor(writer, publisher, maxAttempts: maxAttempts);

        for (var attempt = 1; attempt < maxAttempts; attempt++)
        {
            await processor.ProcessBatchAsync();
            Assert.Equal(attempt, publisher.Calls);
            Assert.Empty(await writer.GetDeadLetteredAsync(10));
            var pending = Assert.Single(await writer.GetUnprocessedAsync(10));
            Assert.Equal(attempt, pending.Attempts);
            Assert.Null(pending.DeadLetteredAt);
        }

        await processor.ProcessBatchAsync();
        Assert.Equal(maxAttempts, publisher.Calls);
        Assert.Empty(await writer.GetUnprocessedAsync(10));
        var dead = Assert.Single(await writer.GetDeadLetteredAsync(10));
        Assert.Equal(message.Id, dead.Id);
        Assert.Equal(maxAttempts, dead.Attempts);
        Assert.NotNull(dead.DeadLetteredAt);
    }

    [ContractFact]
    public async Task Write_ToOneContext_NotVisibleFromAnother()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var ordering = await Backend.OpenOutboxAsync(ContractStores.Isolated());
        var catalog = await Backend.OpenOutboxAsync(ContractStores.Isolated());
        var message = NewMessage("order", 1);
        await ordering.WriteAsync(message);
        Assert.Empty(await catalog.GetUnprocessedAsync(10));
        Assert.Equal(message.Id, Assert.Single(await ordering.GetUnprocessedAsync(10)).Id);
    }

    [ContractFact]
    public async Task MarkAsProcessed_OnlyAffectsOwnContext()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var ordering = await Backend.OpenOutboxAsync(ContractStores.Isolated());
        var catalog = await Backend.OpenOutboxAsync(ContractStores.Isolated());
        var left = NewMessage("order", 1);
        var right = NewMessage("product", 1);
        await ordering.WriteAsync(left);
        await catalog.WriteAsync(right);
        await ordering.MarkAsProcessedAsync(left.SequencePosition);
        Assert.Empty(await ordering.GetUnprocessedAsync(10));
        Assert.Equal(right.Id, Assert.Single(await catalog.GetUnprocessedAsync(10)).Id);
    }

    [ContractFact]
    public async Task ResetDeadLettered_DoesNotTouchAnotherContext()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var ordering = await Backend.OpenOutboxAsync(ContractStores.Isolated());
        var catalog = await Backend.OpenOutboxAsync(ContractStores.Isolated());
        var left = NewMessage("order", 1, attempts: 4);
        var right = NewMessage("product", 1, attempts: 4);
        await ordering.WriteAsync(left);
        await catalog.WriteAsync(right);
        await ordering.MarkAsDeadLetteredAsync(left.SequencePosition);
        await catalog.MarkAsDeadLetteredAsync(right.SequencePosition);
        Assert.True(await ordering.ResetDeadLetteredAsync(left.SequencePosition));
        var requeued = Assert.Single(await ordering.GetUnprocessedAsync(10));
        Assert.Equal(left.Id, requeued.Id);
        Assert.Equal(0, requeued.Attempts);
        Assert.Null(requeued.DeadLetteredAt);
        var otherDead = Assert.Single(await catalog.GetDeadLetteredAsync(10));
        Assert.Equal(right.Id, otherDead.Id);
        Assert.NotNull(otherDead.DeadLetteredAt);
        Assert.Empty(await catalog.GetUnprocessedAsync(10));
        await ordering.MarkAsDeadLetteredAsync(left.SequencePosition);
        var extra = NewMessage("order", 2, attempts: 4);
        await ordering.WriteAsync(extra);
        await ordering.MarkAsDeadLetteredAsync(extra.SequencePosition);
        Assert.Equal(2, await ordering.ResetAllDeadLetteredAsync());
        Assert.Empty(await ordering.GetDeadLetteredAsync(10));
        Assert.Equal(right.Id, Assert.Single(await catalog.GetDeadLetteredAsync(10)).Id);
    }

    [ContractFact]
    public async Task AppendAsync_WithOutboxEnabled_WritesEventAndOutboxInSameTransaction()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        SkipUnless(Cap.AppendWritesOutboxRows, "This backend does not write outbox rows when an event is appended.");
        var opened = await OpenPublishingAsync();
        var streamId = "test-tenant:TestAggregate:" + Guid.NewGuid().ToString("N");
        var @event = new ContractOutboxEvent { Id = Guid.NewGuid(), Timestamp = DateTime.UtcNow, Value = "test" };
        await opened.Store.AppendAsync(StreamId.Parse(streamId), [new TaggedEvent(@event, [Tag.Parse("tag:test-tag")])], metadata: new EventMetadata());
        Assert.Equal(@event.Id, Assert.Single(await opened.Store.ReadStreamAsync(StreamId.Parse(streamId))).Event.Id);
        Assert.Equal(streamId, Assert.Single(await opened.RequireOutbox().GetUnprocessedAsync(10)).StreamId);
    }

    [ContractFact]
    public async Task AppendAsync_WithOutboxEnabled_CopiesFrameBytesNotClrReserialize()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        SkipUnless(Cap.AppendWritesOutboxRows, "This backend does not write outbox rows when an event is appended.");
        var opened = await OpenPublishingAsync();
        var streamId = "test-tenant:TestAggregate:" + Guid.NewGuid().ToString("N");
        var @event = new ContractOutboxEvent { Id = Guid.NewGuid(), Timestamp = DateTime.UtcNow, Value = "frame-copy" };
        await opened.Store.AppendAsync(
            StreamId.Parse(streamId),
            [new TaggedEvent(@event, [Tag.Parse("tag:test-tag")])],
            metadata: new EventMetadata { UserId = "outbox-user" });
        var recorded = Assert.Single(await opened.Log.ReadStreamAsync(StreamId.Parse(streamId)));
        var outbox = Assert.Single(await opened.RequireOutbox().GetUnprocessedAsync(10));
        Assert.Equal(recorded.EventType, outbox.EventType);
        Assert.Equal(recorded.SchemaVersion, outbox.SchemaVersion);
        Assert.Equal(recorded.CodecId, outbox.CodecId);
        AssertStoredPayload(recorded.Payload.ToArray(), outbox.Payload, recorded.CodecId);
        Assert.Equal("backend-contract.outbox-event", outbox.EventType);
        Assert.Contains("frame-copy", Encoding.UTF8.GetString(outbox.Payload.Span), StringComparison.Ordinal);
        Assert.Contains("outbox-user", Encoding.UTF8.GetString(recorded.Metadata.Span), StringComparison.Ordinal);
        Assert.DoesNotContain("outbox-user", outbox.Metadata, StringComparison.Ordinal);
    }

    [ContractFact]
    public async Task AppendAsync_WithOutboxDisabled_DoesNotWriteToOutbox()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        SkipUnless(Cap.AppendWritesOutboxRows, "This backend does not write outbox rows when an event is appended.");
        var opened = await OpenPublishingAsync(enableOutbox: false);
        var streamId = "test-tenant:TestAggregate:" + Guid.NewGuid().ToString("N");
        await opened.Store.AppendAsync(StreamId.Parse(streamId), [new ContractOutboxEvent { Id = Guid.NewGuid(), Timestamp = DateTime.UtcNow, Value = "off" }]);
        Assert.Single(await opened.Store.ReadStreamAsync(StreamId.Parse(streamId)));
        Assert.Empty(await opened.RequireOutbox().GetUnprocessedAsync(10));
    }

    [ContractFact]
    public async Task AppendAsync_WithTransactionRollback_RollsBackBothEventAndOutbox()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        SkipUnless(Cap.AppendWritesOutboxRows, "This backend does not write outbox rows when an event is appended.");
        var opened = await OpenPublishingAsync();
        var streamId = "test-tenant:TestAggregate:" + Guid.NewGuid().ToString("N");
        var event1 = new ContractOutboxEvent { Id = Guid.NewGuid(), Timestamp = DateTime.UtcNow, Value = "one" };
        await opened.Store.AppendAsync(StreamId.Parse(streamId), [event1]);
        await Assert.ThrowsAsync<ConcurrencyException>(() => opened.Store.AppendAsync(
            StreamId.Parse(streamId),
            [new ContractOutboxEvent { Id = Guid.NewGuid(), Timestamp = DateTime.UtcNow, Value = "two" }],
            expectedVersion: 5));
        var stored = Assert.Single(await opened.Store.ReadStreamAsync(StreamId.Parse(streamId)));
        Assert.Equal(event1.Id, stored.Event.Id);
        Assert.Single(await opened.RequireOutbox().GetUnprocessedAsync(10));
    }

    [ContractFact]
    public async Task AppendAsync_WithMultipleEvents_WritesAllToOutbox()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        SkipUnless(Cap.AppendWritesOutboxRows, "This backend does not write outbox rows when an event is appended.");
        var opened = await OpenPublishingAsync();
        var streamId = "test-tenant:TestAggregate:" + Guid.NewGuid().ToString("N");
        await opened.Store.AppendAsync(StreamId.Parse(streamId), [
            new ContractOutboxEvent { Id = Guid.NewGuid(), Timestamp = DateTime.UtcNow, Value = "a" },
            new ContractOutboxEvent { Id = Guid.NewGuid(), Timestamp = DateTime.UtcNow, Value = "b" },
            new ContractOutboxEvent { Id = Guid.NewGuid(), Timestamp = DateTime.UtcNow, Value = "c" }
        ]);
        Assert.Equal(3, (await opened.Store.ReadStreamAsync(StreamId.Parse(streamId))).Count);
        var outboxMessages = await opened.RequireOutbox().GetUnprocessedAsync(10);
        Assert.Equal(3, outboxMessages.Count);
        Assert.All(outboxMessages, message => Assert.Equal(streamId, message.StreamId));
    }

    [ContractFact]
    public async Task OutboxWriter_ProcessingFlow_MarksMessagesAsProcessed()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        SkipUnless(Cap.AppendWritesOutboxRows, "This backend does not write outbox rows when an event is appended.");
        var opened = await OpenPublishingAsync(lease: TimeSpan.Zero);
        var streamId = "test-tenant:TestAggregate:" + Guid.NewGuid().ToString("N");
        await opened.Store.AppendAsync(StreamId.Parse(streamId), [new ContractOutboxEvent { Id = Guid.NewGuid(), Timestamp = DateTime.UtcNow, Value = "p" }]);
        var message = Assert.Single(await opened.RequireOutbox().GetUnprocessedAsync(10));
        await opened.RequireOutbox().MarkAsProcessedAsync(message.SequencePosition);
        Assert.Empty(await opened.RequireOutbox().GetUnprocessedAsync(10));
    }

    [ContractFact]
    public async Task OutboxWriter_AppendedRow_StartsWithNoPublishers()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        SkipUnless(Cap.AppendWritesOutboxRows, "This backend does not write outbox rows when an event is appended.");
        var opened = await OpenPublishingAsync(lease: TimeSpan.Zero);
        await opened.Store.AppendAsync(Stream(), [new ContractOutboxEvent { Id = Guid.NewGuid(), Timestamp = DateTime.UtcNow, Value = "n" }]);
        var message = Assert.Single(await opened.RequireOutbox().GetUnprocessedAsync(10));
        Assert.Equal(0, message.PublishedTo);
        await opened.RequireOutbox().RecordFailureAsync(message.SequencePosition, "partial", publishedTo: 0b01);
        Assert.Equal(0b01, Assert.Single(await opened.RequireOutbox().GetUnprocessedAsync(10)).PublishedTo);
    }

    [ContractFact]
    public async Task OutboxWriter_FailureRecording_TracksFailedAttempts()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        SkipUnless(Cap.AppendWritesOutboxRows, "This backend does not write outbox rows when an event is appended.");
        var opened = await OpenPublishingAsync(lease: TimeSpan.Zero);
        await opened.Store.AppendAsync(Stream(), [new ContractOutboxEvent { Id = Guid.NewGuid(), Timestamp = DateTime.UtcNow, Value = "f" }]);
        var message = Assert.Single(await opened.RequireOutbox().GetUnprocessedAsync(10));
        await opened.RequireOutbox().RecordFailureAsync(message.SequencePosition, "nope");
        var again = Assert.Single(await opened.RequireOutbox().GetUnprocessedAsync(10));
        Assert.Equal(1, again.Attempts);
        Assert.Equal("nope", again.LastError);
    }

    [ContractFact]
    public async Task AppendAsync_EnableOutbox_WithoutWriter_StillWritesRows()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        SkipUnless(Cap.AppendWritesOutboxRows, "This backend does not write outbox rows when an event is appended.");
        var opened = await OpenPublishingAsync();
        var streamId = Stream();
        await opened.Store.AppendAsync(streamId, [new ContractOutboxEvent { Id = Guid.NewGuid(), Timestamp = DateTime.UtcNow, Value = "solo" }]);
        var recorded = Assert.Single(await opened.Log.ReadStreamAsync(streamId));
        var reader = await Backend.OpenOutboxAsync(new ContractStoreOptions
        {
            SchemaName = opened.SchemaName,
            Tenancy = Tenancy.Shared,
            OutboxClaimLease = TimeSpan.Zero
        });
        var outbox = Assert.Single(await reader.GetUnprocessedAsync(10));
        Assert.Equal(recorded.CodecId, outbox.CodecId);
        AssertStoredPayload(recorded.Payload.ToArray(), outbox.Payload, recorded.CodecId);
    }

    [ContractFact]
    public async Task AppendAsync_LogEnvelope_WritesOutboxOnlyWhenTheCallerAttachesANotice()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        SkipUnless(Cap.AppendWritesOutboxRows, "This backend does not write outbox rows when an event is appended.");
        var opened = await OpenPublishingAsync();
        var plain = Stream();
        var payload = Encoding.UTF8.GetBytes("""{"Kind":"v2"}""");
        await opened.Log.AppendAsync(plain, [new AppendEvent(
            "contract.outbox.envelope",
            payload,
            schemaVersion: 2,
            codecId: EventCodec.Json,
            tags: [Tag.Parse("tag:env")])]);
        Assert.Empty(await opened.RequireOutbox().GetUnprocessedAsync(10));

        var noticed = Stream();
        var noticePayload = Encoding.UTF8.GetBytes("""{"Kind":"notice"}""");
        var notice = new OutboundEvent(
            "contract.outbox.notice",
            noticePayload,
            schemaVersion: 3,
            codecId: 2);
        await opened.Log.AppendAsync(noticed, [new AppendEvent(
            "contract.outbox.envelope",
            payload,
            schemaVersion: 2,
            codecId: EventCodec.Json,
            tags: [Tag.Parse("tag:env")],
            outbound: notice)]);
        var row = Assert.Single(await opened.RequireOutbox().GetUnprocessedAsync(10));
        Assert.Equal("contract.outbox.notice", row.EventType);
        Assert.Equal(3, row.SchemaVersion);
        Assert.Equal(2, row.CodecId);
        Assert.Equal(noticePayload, row.Payload.ToArray());
    }

    [ContractFact]
    public async Task SameEventId_OnTwoStreams_WithOutbox_AppendsBothRows()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var opened = await OpenPublishingAsync();
        var id = Guid.NewGuid();
        var metadata = Encoding.UTF8.GetBytes($"{{\"EventId\":\"{id:D}\"}}");
        var payload = """{"n":1}"""u8.ToArray();
        var first = StreamId.For("alpha", "Order", Guid.NewGuid().ToString("N"));
        var second = StreamId.For("beta", "Order", Guid.NewGuid().ToString("N"));
        var notice = new OutboundEvent("contract.outbox.same-id", payload, metadata);
        var one = new AppendEvent("contract.outbox.same-id", payload, metadata, outbound: notice);
        await opened.Log.AppendAsync(first, [one]);
        await opened.Log.AppendAsync(second, [one]);

        var rows = await opened.RequireOutbox().GetUnprocessedAsync(10);
        Assert.Equal(2, rows.Count);
        Assert.All(rows, row => Assert.Equal(id, row.Id));
        Assert.Equal(2, rows.Select(row => row.SequencePosition).Distinct().Count());
    }

    [ContractFact]
    public async Task Position_Addressing_ChangesOnlyTheNamedRow()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.Zero));
        var shared = Guid.NewGuid();
        await writer.WriteAsync(NewMessage("s", 1, id: shared));
        await writer.WriteAsync(NewMessage("s", 2, id: shared));

        await writer.RecordFailureAsync(1, "only-one");
        var failed = await writer.GetUnprocessedAsync(10);
        Assert.Equal(1, failed.Single(row => row.SequencePosition == 1).Attempts);
        Assert.Equal(0, failed.Single(row => row.SequencePosition == 2).Attempts);

        await writer.MarkAsDeadLetteredAsync(1);
        Assert.Equal(1, Assert.Single(await writer.GetDeadLetteredAsync(10)).SequencePosition);
        Assert.Equal(2, Assert.Single(await writer.GetUnprocessedAsync(10)).SequencePosition);

        Assert.True(await writer.ResetDeadLetteredAsync(1));
        Assert.Equal(2, (await writer.GetUnprocessedAsync(10)).Count);

        await writer.MarkAsProcessedAsync(2);
        Assert.Equal(1, Assert.Single(await writer.GetUnprocessedAsync(10)).SequencePosition);
    }

    [ContractFact]
    public async Task ZeroRetention_DeletesTheSentRow_AndLeavesTheOthers()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(
            outboxClaimLease: TimeSpan.Zero,
            outboxSentRetention: TimeSpan.Zero));
        await writer.WriteAsync(NewMessage("s", 1));
        await writer.WriteAsync(NewMessage("s", 2));
        await writer.WriteAsync(NewMessage("s", 3));
        await writer.MarkAsDeadLetteredAsync(3);
        await writer.MarkAsProcessedAsync(1);

        Assert.Equal(2, await OutboxRows.CountAsync(writer));
        var pending = Assert.Single(await writer.GetUnprocessedAsync(10));
        Assert.Equal(2, pending.SequencePosition);
        Assert.Equal(3, Assert.Single(await writer.GetDeadLetteredAsync(10)).SequencePosition);

        await writer.MarkAsProcessedAsync(3);
        Assert.Equal(2, await OutboxRows.CountAsync(writer));
        Assert.Equal(3, Assert.Single(await writer.GetDeadLetteredAsync(10)).SequencePosition);
    }

    [ContractFact]
    public async Task DeleteSentAsync_RemovesOnlyExpiredSentRows_InBatches()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(
            outboxClaimLease: TimeSpan.FromHours(1),
            outboxSentRetention: TimeSpan.FromDays(7)));
        for (var i = 1; i <= 8; i++)
            await writer.WriteAsync(NewMessage("s", i));
        await writer.MarkAsProcessedAsync(1);
        await writer.MarkAsProcessedAsync(2);
        await writer.MarkAsProcessedAsync(3);
        await writer.MarkAsProcessedAsync(4);
        await writer.MarkAsProcessedAsync(5);
        await writer.MarkAsProcessedAsync(6);
        await writer.MarkAsDeadLetteredAsync(7);
        Assert.Equal(8, Assert.Single(await writer.GetUnprocessedAsync(10)).SequencePosition);

        foreach (var position in new long[] { 1, 2, 3, 4, 5 })
            await OutboxRows.AgeSentAsync(writer, position, TimeSpan.FromDays(8));

        Assert.Equal(2, await writer.DeleteSentAsync(2));
        Assert.Equal(2, await writer.DeleteSentAsync(2));
        Assert.Equal(1, await writer.DeleteSentAsync(2));
        Assert.Equal(0, await writer.DeleteSentAsync(2));
        Assert.Equal(3, await OutboxRows.CountAsync(writer));
        Assert.Empty(await writer.GetUnprocessedAsync(10));
        Assert.Equal(7, Assert.Single(await writer.GetDeadLetteredAsync(10)).SequencePosition);
    }

    [ContractFact]
    public async Task InfiniteRetention_DeletesNothing()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(
            outboxSentRetention: Timeout.InfiniteTimeSpan));
        await writer.WriteAsync(NewMessage("s", 1));
        await writer.MarkAsProcessedAsync(1);
        await OutboxRows.AgeSentAsync(writer, 1, TimeSpan.FromDays(30));
        Assert.Equal(0, await writer.DeleteSentAsync(10));
        Assert.Equal(1, await OutboxRows.CountAsync(writer));
    }

    [ContractFact]
    public async Task ConcurrentSweeps_DeleteEachExpiredRowOnce()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(
            outboxSentRetention: TimeSpan.FromMinutes(1)));
        const int count = 3000;
        for (var start = 1; start <= count; start += 40)
        {
            var batch = new List<OutboxMessage>();
            var end = Math.Min(count, start + 39);
            for (var i = start; i <= end; i++)
                batch.Add(NewMessage("s", i));
            await writer.WriteBatchAsync(batch);
        }

        for (var start = 1; start <= count; start += 100)
        {
            var rows = await writer.GetUnprocessedAsync(100);
            foreach (var row in rows)
                await writer.MarkAsProcessedAsync(row.SequencePosition);
        }

        for (var i = 1; i <= count; i++)
            await OutboxRows.AgeSentAsync(writer, i, TimeSpan.FromMinutes(2));

        var first = writer.DeleteSentAsync(count);
        var second = writer.DeleteSentAsync(count);
        await Task.WhenAll(first, second);
        Assert.Equal(count, first.Result + second.Result);
        Assert.Equal(0, await OutboxRows.CountAsync(writer));
    }

    [ContractFact]
    public async Task Claim_AfterDeletingOlderRows_StartsAtTheOldestPending()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(
            outboxClaimLease: TimeSpan.Zero,
            outboxSentRetention: TimeSpan.Zero));
        await writer.WriteAsync(NewMessage("s", 1));
        await writer.WriteAsync(NewMessage("s", 2));
        await writer.WriteAsync(NewMessage("s", 4));
        await writer.MarkAsProcessedAsync(1);
        await writer.MarkAsProcessedAsync(2);
        Assert.Equal(4, Assert.Single(await writer.GetUnprocessedAsync(10)).SequencePosition);
    }

    [ContractFact]
    public async Task TwoClaims_AtOnce_TakeDisjointRows()
    {
        SkipUnless(Cap.HasOutboxStore, "This backend does not have an outbox yet.");
        var writer = await Backend.OpenOutboxAsync(ContractStores.Isolated(outboxClaimLease: TimeSpan.FromHours(1)));
        for (var i = 1; i <= 20; i++)
            await writer.WriteAsync(NewMessage("s", i));

        var left = writer.GetUnprocessedAsync(20);
        var right = writer.GetUnprocessedAsync(20);
        await Task.WhenAll(left, right);
        var positions = left.Result.Select(row => row.SequencePosition)
            .Concat(right.Result.Select(row => row.SequencePosition))
            .ToArray();
        Assert.Equal(20, positions.Length);
        Assert.Equal(20, positions.Distinct().Count());
    }

    private Task<ContractEventStore> OpenPublishingAsync(bool enableOutbox = true, TimeSpan? lease = null)
        => Backend.OpenEventStoreAsync(ContractStores.Isolated(
            tenancy: Tenancy.Shared,
            enableOutbox: enableOutbox,
            includeOutboxReader: true,
            outboxClaimLease: lease,
            eventTypes: [typeof(ContractOutboxEvent)],
            publishedEvents: ContractPublication.DeclarePassThrough));

    private static StreamId Stream() => StreamId.For("test-tenant", "TestAggregate", Guid.NewGuid().ToString("N"));

    private static OutboxMessage NewMessage(string stream, long sequence, int schemaVersion = 1, byte codecId = 1, int attempts = 0, Guid? id = null)
        => new()
        {
            Id = id ?? Guid.NewGuid(),
            EventType = "contract.outbox",
            SchemaVersion = schemaVersion,
            CodecId = codecId,
            Payload = "{}"u8.ToArray(),
            Metadata = "{}",
            CreatedAt = DateTime.UtcNow,
            Attempts = attempts,
            StreamId = stream,
            SequencePosition = sequence
        };

    private sealed class RecordingPublisher : IOutboxPublisher
    {
        public bool ShouldFail { get; set; }
        public int FailuresLeft { get; set; }
        public int Calls { get; private set; }
        public List<OutboxMessage> Published { get; } = [];

        public Task PublishAsync(OutboxMessage message, CancellationToken cancellationToken = default)
        {
            Calls++;
            if (ShouldFail)
                throw new InvalidOperationException("Simulated publish failure");
            if (FailuresLeft > 0)
            {
                FailuresLeft--;
                throw new InvalidOperationException("Simulated publish failure");
            }

            Published.Add(message);
            return Task.CompletedTask;
        }
    }

    private sealed class BatchProcessor : OutboxProcessor
    {
        public BatchProcessor(IOutboxWriter writer, IOutboxPublisher publisher, int maxAttempts)
            : base(writer, publisher, NullLogger<OutboxProcessor>.Instance, TimeSpan.FromSeconds(5), batchSize: 100, maxAttempts)
        {
        }

        public BatchProcessor(IOutboxWriter writer, IReadOnlyList<IOutboxPublisher> publishers, int maxAttempts)
            : base(writer, publishers, NullLogger<OutboxProcessor>.Instance, lifetime: null, TimeSpan.FromSeconds(5), batchSize: 100, maxAttempts)
        {
        }

        public Task ProcessBatchAsync()
            => base.ProcessBatchAsync(CancellationToken.None);
    }
}
