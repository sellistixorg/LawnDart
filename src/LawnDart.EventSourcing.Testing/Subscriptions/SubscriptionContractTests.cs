using System.Diagnostics;
using LawnDart.EventStore;

namespace LawnDart.EventSourcing.Testing;

public abstract class SubscriptionContractTests : ContractSuite
{
    protected SubscriptionContractTests(IContractBackend backend)
        : base(backend)
    {
    }

    [ContractFact]
    public async Task Global_CatchUp_Then_Live()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        await using var handle = SubscriptionsOf(opened).Subscribe("sub-global", fromSequence: 1);
        var readTask = ReadExactlyAsync(handle, 3, TimeSpan.FromSeconds(15));
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        var received = await readTask;
        Assert.Equal(new long[] { 1, 2, 3 }, received.Select(e => e.SequencePosition));
    }

    [ContractFact]
    public async Task Stream_Scope_Isolates_Other_Streams()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        await opened.Store.AppendAsync(StreamId.Parse("test:a"), [ContractEvent.Tick()]);
        await opened.Store.AppendAsync(StreamId.Parse("test:b"), [ContractEvent.Tick()]);
        await opened.Store.AppendAsync(StreamId.Parse("test:a"), [ContractEvent.Tick()]);
        await using var handle = SubscriptionsOf(opened).Subscribe(
            "sub-stream",
            fromSequence: 1,
            EventSubscriptionFilter.ForStream(StreamId.Parse("test:a")));
        var received = await ReadExactlyAsync(handle, 2, TimeSpan.FromSeconds(15));
        Assert.All(received, e => Assert.Equal(StreamId.Parse("test:a"), e.StreamId));
        Assert.Equal(new long[] { 1, 3 }, received.Select(e => e.SequencePosition));
    }

    [ContractFact]
    public async Task Query_Scope_Matches_ReadByQuery()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [new TaggedEvent(ContractEvent.Tick(), [Tag.Parse("order:1")])]);
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [new TaggedEvent(ContractEvent.Tick(), [Tag.Parse("tag:other")])]);
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [new TaggedEvent(ContractEvent.Tick(), [Tag.Parse("order:1")])]);
        var query = Query.FromItems(QueryItem.ByTags(Tag.Parse("order:1")));
        var expected = (await opened.Store.ReadByQueryAsync(query)).Events.Select(e => e.SequencePosition).ToArray();
        await using var handle = SubscriptionsOf(opened).Subscribe(
            "sub-query",
            fromSequence: 1,
            EventSubscriptionFilter.ForQuery(query));
        var received = await ReadExactlyAsync(handle, expected.Length, TimeSpan.FromSeconds(15));
        Assert.Equal(expected, received.Select(e => e.SequencePosition));
    }

    [ContractFact]
    public async Task FromSequence_Is_Inclusive()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick(), ContractEvent.Tick(), ContractEvent.Tick()]);
        await using var handle = SubscriptionsOf(opened).Subscribe("sub-inclusive", fromSequence: 2);
        var received = await ReadExactlyAsync(handle, 2, TimeSpan.FromSeconds(15));
        Assert.Equal(new long[] { 2, 3 }, received.Select(e => e.SequencePosition));
    }

    [ContractFact]
    public async Task Idle_Then_Append_Delivers()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        await using var handle = SubscriptionsOf(opened).Subscribe("sub-idle", fromSequence: 1);
        await Task.Delay(80);
        var readTask = ReadExactlyAsync(handle, 1, TimeSpan.FromSeconds(10));
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        var received = await readTask;
        Assert.Equal(1, received[0].SequencePosition);
    }

    [ContractFact]
    public async Task Client_Reconnect_With_LastSequence_Plus_One()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick(), ContractEvent.Tick(), ContractEvent.Tick()]);
        await using (var first = SubscriptionsOf(opened).Subscribe("sub-reconnect", fromSequence: 1))
        {
            var batch = await ReadExactlyAsync(first, 2, TimeSpan.FromSeconds(15));
            Assert.Equal(new long[] { 1, 2 }, batch.Select(e => e.SequencePosition));
        }

        await using var second = SubscriptionsOf(opened).Subscribe("sub-reconnect-2", fromSequence: 3);
        var rest = await ReadExactlyAsync(second, 1, TimeSpan.FromSeconds(15));
        Assert.Equal(3, rest[0].SequencePosition);
    }

    [ContractFact]
    public async Task Dispose_Stops_Delivery()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        var handle = SubscriptionsOf(opened).Subscribe("sub-dispose", fromSequence: 1);
        _ = await ReadExactlyAsync(handle, 1, TimeSpan.FromSeconds(15));
        await handle.DisposeAsync();
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        await Task.Delay(150);
        Assert.True(handle.Events.Completion.IsCompleted);
        Assert.False(await handle.Events.WaitToReadAsync());
    }

    [ContractFact]
    public async Task Slow_Consumer_No_Silent_Loss()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated(subscriptionChannelCapacity: 1));
        await using var handle = SubscriptionsOf(opened).Subscribe("sub-slow", fromSequence: 1);
        for (var i = 0; i < 5; i++)
            await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        var received = await ReadExactlyAsync(handle, 5, TimeSpan.FromSeconds(30));
        Assert.Equal(new long[] { 1, 2, 3, 4, 5 }, received.Select(e => e.SequencePosition));
    }

    [ContractFact]
    public async Task MultiContext_Subscriptions_Are_Isolated()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        var ordering = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        var catalog = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        await using var oh = SubscriptionsOf(ordering).Subscribe("o", fromSequence: 1);
        await using var ch = SubscriptionsOf(catalog).Subscribe("c", fromSequence: 1);
        await ordering.Store.AppendAsync(StreamId.Parse("Order:1"), [ContractEvent.Tick()]);
        await catalog.Store.AppendAsync(StreamId.Parse("Product:1"), [ContractEvent.Tick()]);
        var o = await ReadExactlyAsync(oh, 1, TimeSpan.FromSeconds(15));
        var c = await ReadExactlyAsync(ch, 1, TimeSpan.FromSeconds(15));
        Assert.Equal("Order:1", o[0].StreamId.ToString());
        Assert.Equal("Product:1", c[0].StreamId.ToString());
    }

    [ContractFact]
    public async Task Load_Smoke_Sustained_Append_With_Global_Subscriber()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        await using var handle = SubscriptionsOf(opened).Subscribe("sub-load", fromSequence: 1);
        var readTask = ReadExactlyAsync(handle, 40, TimeSpan.FromSeconds(60));
        for (var i = 0; i < 40; i++)
            await opened.Store.AppendAsync(StreamId.Parse("test:load"), [ContractEvent.Tick()]);
        var received = await readTask;
        Assert.Equal(40, received.Count);
        Assert.Equal(Enumerable.Range(1, 40).Select(i => (long)i), received.Select(e => e.SequencePosition));
    }

    [ContractFact]
    public async Task SameProcessSubscriber_WakesBeforeThePollInterval()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        var opened = await Backend.OpenEventStoreAsync(
            ContractStores.Isolated(subscriptionPollInterval: TimeSpan.FromSeconds(30)));
        var signal = SignalsOf(opened).NewEvents;
        var counters = SignalCountersOf(opened);
        await using var handle = SubscriptionsOf(opened).Subscribe("sub-wake", fromSequence: 1);
        var read = ReadExactlyAsync(handle, 1, TimeSpan.FromSeconds(5));
        await WaitForWaitersAsync(counters, 1);
        var started = Stopwatch.StartNew();
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        var received = await read;
        Assert.True(started.Elapsed < TimeSpan.FromSeconds(2), $"woke after {started.Elapsed}");
        Assert.Equal(1, received[0].SequencePosition);
        Assert.True(signal.Position >= 1);
        AssertCommitSignalCount(counters.NotifyCount);
    }

    [ContractFact]
    public async Task FailedAppend_DoesNotSignal()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        var signal = SignalsOf(opened).NewEvents;
        var counters = opened.SignalCounters;
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        var count = counters?.NotifyCount;
        var position = signal.Position;
        await Assert.ThrowsAsync<ConcurrencyException>(() =>
            opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()], expectedVersion: 0));
        if (counters is not null)
            Assert.Equal(count, counters.NotifyCount);
        Assert.Equal(position, signal.Position);
        Assert.Single(await opened.Store.ReadStreamAsync(StreamId.Parse("test:s1")));
    }

    [ContractFact]
    public async Task Signal_IsRaisedOnlyAfterCommit()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        SkipUnless(
            Cap.CanPauseBeforeCommit,
            "This backend's append commits before the call returns, so there is no moment to pause before commit.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        var signal = SignalsOf(opened).NewEvents;
        var counters = opened.SignalCounters;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        opened.Hooks.PauseNextAppendBeforeCommit(entered, release);
        var append = opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(15));
        if (counters is not null)
            Assert.Equal(0, counters.NotifyCount);
        Assert.Equal(0, signal.Position);
        Assert.False(append.IsCompleted);
        release.TrySetResult();
        var result = await append.WaitAsync(TimeSpan.FromSeconds(15));
        if (counters is not null)
            AssertCommitSignalCount(counters.NotifyCount);
        Assert.Equal(result.SequencePositions[^1], signal.Position);
    }

    [ContractFact]
    public async Task SignalNeverFired_PollStillDelivers()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        SkipUnless(Cap.CanTurnOffNewEventsSignal, "This backend cannot turn off the new-events signal.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated(
            publishNewEventsSignal: false,
            subscriptionPollInterval: TimeSpan.FromMilliseconds(50)));
        var signal = SignalsOf(opened).NewEvents;
        var counters = opened.SignalCounters;
        await using var handle = SubscriptionsOf(opened).Subscribe("sub-poll", fromSequence: 1);
        var read = ReadExactlyAsync(handle, 2, TimeSpan.FromSeconds(5));
        if (counters is not null)
            await WaitForWaitersAsync(counters, 1);
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick(), ContractEvent.Tick()]);
        var received = await read;
        if (counters is not null)
            Assert.Equal(0, counters.NotifyCount);
        Assert.Equal(0, signal.Position);
        Assert.Equal(new long[] { 1, 2 }, received.Select(e => e.SequencePosition));
    }

    [ContractFact]
    public async Task PagedSubscription_DeliversEveryEvent()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated(subscriptionBatchSize: 2));
        for (var i = 0; i < 5; i++)
            await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        await using var handle = SubscriptionsOf(opened).Subscribe("paged", fromSequence: 1);
        var received = await ReadExactlyAsync(handle, 5, TimeSpan.FromSeconds(15));
        Assert.Equal(new long[] { 1, 2, 3, 4, 5 }, received.Select(e => e.SequencePosition));
    }

    [ContractFact]
    public async Task FailedSubscription_CompletesWithSubscriptionFailedException()
    {
        SkipUnless(Cap.RunsLiveSubscriptionTests, "This backend does not run the live subscription suite yet.");
        SkipUnless(
            Cap.CanBreakLiveReads,
            "This backend has no table to rename while a subscription is reading.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        await using var handle = SubscriptionsOf(opened).Subscribe("failsub", fromSequence: 1);
        await ReadExactlyAsync(handle, 1, TimeSpan.FromSeconds(15));
        await opened.Hooks.BreakLiveReadsAsync();
        var completed = await Task.WhenAny(handle.Events.Completion, Task.Delay(TimeSpan.FromSeconds(20)));
        Assert.Same(handle.Events.Completion, completed);
        var ex = await Assert.ThrowsAsync<EventSubscriptionFailedException>(() => handle.Events.Completion);
        Assert.Equal("failsub", ex.SubscriberId);
    }

    private void AssertCommitSignalCount(long generation)
    {
        if (Cap.CommittedAppendMayEchoSignal)
            Assert.InRange(generation, 1, 2);
        else
            Assert.Equal(1, generation);
    }
}
