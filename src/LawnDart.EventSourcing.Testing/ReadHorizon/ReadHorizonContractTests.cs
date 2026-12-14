using System.Text.RegularExpressions;
using LawnDart;
using LawnDart.EventStore;
using LawnDart.Metadata;
using Microsoft.Extensions.Logging;

namespace LawnDart.EventSourcing.Testing;

/// <summary>
/// An open append must not let a later commit skip it.
/// Backends without a read horizon skip these tests.
/// </summary>
public abstract class ReadHorizonContractTests : ContractSuite
{
    protected ReadHorizonContractTests(IContractBackend backend)
        : base(backend)
    {
    }

    [ContractFact]
    public Task OpenAppend_DoesNotLetALaterCommitSkipIt_SnapshotOff()
        => RunOpenAppend(false);

    [ContractFact]
    public Task OpenAppend_DoesNotLetALaterCommitSkipIt_SnapshotOn()
        => RunOpenAppend(true);

    private async Task RunOpenAppend(bool readCommittedSnapshot)
    {
        SkipUnless(
            Cap.HasReadHorizon && Cap.CanPauseBeforeCommit,
            "This backend's append commits in the same call and has no read horizon.");

        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated(readCommittedSnapshot: readCommittedSnapshot));
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        await using var handle = SubscriptionsOf(opened).Subscribe("ord-sub", fromSequence: 1);
        var first = await ReadExactlyAsync(handle, 1, TimeSpan.FromSeconds(15));
        Assert.Equal(1, first[0].SequencePosition);

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        opened.Hooks.PauseNextAppendBeforeCommit(entered, release);
        var slow = opened.Store.AppendAsync(StreamId.Parse("test:slow"), [ContractEvent.Tick()]);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(15));
        var fast = await opened.Store.AppendAsync(StreamId.Parse("test:fast"), [ContractEvent.Tick()]);
        var during = await DrainAsync(handle, TimeSpan.FromSeconds(1));
        Assert.DoesNotContain(during, e => e.SequencePosition == fast.SequencePositions[0]);
        if (readCommittedSnapshot)
            Assert.Equal(1, await opened.Store.GetCurrentSequenceAsync());

        release.TrySetResult();
        var slowResult = await slow.WaitAsync(TimeSpan.FromSeconds(15));
        var rest = await ReadExactlyAsync(handle, 2, TimeSpan.FromSeconds(15));
        Assert.Equal(
            new[] { slowResult.SequencePositions[0], fast.SequencePositions[0] },
            rest.Select(e => e.SequencePosition));
        Assert.Equal(fast.SequencePositions[0], await opened.Store.GetCurrentSequenceAsync());
    }

    [ContractFact]
    public Task HeldAppend_LongerThanGrace_IsSkippedWithAWarning_SnapshotOff()
        => RunHeldPastGrace(false);

    [ContractFact]
    public Task HeldAppend_LongerThanGrace_IsSkippedWithAWarning_SnapshotOn()
        => RunHeldPastGrace(true);

    private async Task RunHeldPastGrace(bool readCommittedSnapshot)
    {
        SkipUnless(
            Cap.HasReadHorizon && Cap.CanPauseBeforeCommit,
            "This backend's append commits in the same call and has no read horizon.");

        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated(
            readHorizonGracePeriod: TimeSpan.FromMilliseconds(250),
            readCommittedSnapshot: readCommittedSnapshot));
        var first = await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        opened.Hooks.PauseNextAppendBeforeCommit(entered, release);
        var slow = opened.Store.AppendAsync(StreamId.Parse("test:slow"), [ContractEvent.Tick()]);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(15));
        var fast = await opened.Store.AppendAsync(StreamId.Parse("test:fast"), [ContractEvent.Tick()]);

        var head = await WaitForHeadAsync(opened.Store, fast.SequencePositions[0], TimeSpan.FromSeconds(5));
        Assert.Equal(fast.SequencePositions[0], head);
        var during = await opened.Log.ReadByQueryAsync(Query.All());
        Assert.Contains(during.Events, e => e.SequencePosition == fast.SequencePositions[0]);
        Assert.DoesNotContain(during.Events, e => e.StreamId.ToString() == "slow");
        Assert.Contains(during.Events, e => e.SequencePosition == first.SequencePositions[0]);

        var warning = opened.ReadLogEntries().Single(e => e.Level == LogLevel.Warning && e.Message.Contains("Read horizon advanced", StringComparison.Ordinal));
        Assert.Matches(new Regex(@"held for \d+ms by session \d+ \(transaction \d+\)", RegexOptions.CultureInvariant), warning.Message);
        var held = long.Parse(Regex.Match(warning.Message, @"held for (\d+)ms").Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture);
        Assert.True(held > 250, warning.Message);

        release.TrySetResult();
        var slowResult = await slow.WaitAsync(TimeSpan.FromSeconds(15));
        var sawLate = await WaitForLogAsync(
            opened,
            e => e.Level == LogLevel.Error && e.Message.Contains("landed below a read horizon", StringComparison.Ordinal),
            TimeSpan.FromSeconds(5));
        Assert.Contains(slowResult.SequencePositions[0].ToString(System.Globalization.CultureInfo.InvariantCulture), sawLate, StringComparison.Ordinal);
        Assert.Contains("slow", sawLate, StringComparison.Ordinal);
    }

    [ContractFact]
    public Task HeldAppend_ShorterThanGrace_IsReadInOrder()
        => RunHeldWithinGrace(waitForever: false);

    [ContractFact]
    public Task HeldAppend_WaitForever_IsReadInOrder()
        => RunHeldWithinGrace(waitForever: true);

    private async Task RunHeldWithinGrace(bool waitForever)
    {
        SkipUnless(
            Cap.HasReadHorizon && Cap.CanPauseBeforeCommit,
            "This backend's append commits in the same call and has no read horizon.");

        var grace = waitForever ? Timeout.InfiniteTimeSpan : TimeSpan.FromSeconds(10);
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated(readHorizonGracePeriod: grace));
        var first = await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        opened.Hooks.PauseNextAppendBeforeCommit(entered, release);
        var slow = opened.Store.AppendAsync(StreamId.Parse("test:slow"), [ContractEvent.Tick()]);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(15));
        var fast = await opened.Store.AppendAsync(StreamId.Parse("test:fast"), [ContractEvent.Tick()]);
        await Task.Delay(400);
        Assert.Equal(first.SequencePositions[0], await opened.Store.GetCurrentSequenceAsync());
        Assert.DoesNotContain(
            opened.ReadLogEntries(),
            e => e.Level == LogLevel.Warning && e.Message.Contains("Read horizon advanced", StringComparison.Ordinal));

        release.TrySetResult();
        var slowResult = await slow.WaitAsync(TimeSpan.FromSeconds(15));
        var read = await opened.Log.ReadByQueryAsync(Query.All());
        Assert.Equal(
            new[] { first.SequencePositions[0], slowResult.SequencePositions[0], fast.SequencePositions[0] },
            read.Events.Select(e => e.SequencePosition));
        Assert.DoesNotContain(
            opened.ReadLogEntries(),
            e => e.Level == LogLevel.Error && e.Message.Contains("landed below a read horizon", StringComparison.Ordinal));
    }

    [ContractFact]
    public async Task LostCommitReply_ReturnsTheLandedAppend_AndDoesNotRetry()
    {
        SkipUnless(Cap.CanDropCommitReply, "This backend cannot drop a commit reply, because its append has no separate commit step.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        opened.Hooks.DropNextCommitReply();
        var result = await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        Assert.Equal(1, opened.Hooks.CommitAttempts);
        Assert.Equal(1, result.SequencePositions[0]);
        Assert.Single(await opened.Store.ReadStreamAsync(StreamId.Parse("test:s1")));
    }

    [ContractFact]
    public async Task CommitAttemptedThenFailed_IsNotRetried()
    {
        SkipUnless(Cap.CanFailCommit, "This backend cannot fail a commit, because its append has no separate commit step.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        await opened.Store.AppendAsync(StreamId.Parse("test:s1"), [ContractEvent.Tick()]);
        opened.Hooks.FailNextCommit();
        await Assert.ThrowsAsync<InvalidOperationException>(() => opened.Store.AppendAsync(StreamId.Parse("test:s2"), [ContractEvent.Tick()]));
        Assert.Equal(1, opened.Hooks.CommitAttempts);
        Assert.Empty(await opened.Store.ReadStreamAsync(StreamId.Parse("test:s2")));
    }

    [ContractFact]
    public async Task CommitFailed_ThenTheSameAppend_IsStoredOnce()
    {
        SkipUnless(Cap.CanFailCommit, "This backend cannot fail a commit, because its append has no separate commit step.");
        var options = ContractStores.Isolated();
        var opened = await Backend.OpenEventStoreAsync(options);
        var stream = StreamId.Parse("test:s1");
        opened.Hooks.FailNextCommit();
        await Assert.ThrowsAsync<InvalidOperationException>(() => opened.Store.AppendAsync(stream, [ContractEvent.Tick()]));
        Assert.Equal(1, opened.Hooks.CommitAttempts);
        Assert.Empty(await opened.Store.ReadStreamAsync(stream));

        var again = await Backend.OpenEventStoreAsync(options);
        await again.Store.AppendAsync(stream, [ContractEvent.Tick()]);
        Assert.Single(await again.Store.ReadStreamAsync(stream));
    }

    [ContractFact]
    public async Task PausedAppend_KillConnection_NextAppendStillCommits()
    {
        SkipUnless(
            Cap.CanPauseBeforeCommit && Cap.CanKillConnection,
            "This backend cannot kill a connection, because its append does not hold one.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        opened.Hooks.PauseNextAppendBeforeCommit(entered, release);
        var slow = opened.Store.AppendAsync(StreamId.Parse("test:slow"), [ContractEvent.Tick()]);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(15));
        await opened.Hooks.KillOpenConnectionAsync();
        release.TrySetResult();
        await Assert.ThrowsAnyAsync<Exception>(() => slow.WaitAsync(TimeSpan.FromSeconds(15)));
        await opened.Store.AppendAsync(StreamId.Parse("test:next"), [ContractEvent.Tick()]);
        Assert.Single(await opened.Store.ReadStreamAsync(StreamId.Parse("test:next")));
    }

    [ContractFact]
    public async Task LostReply_WhenReadBackFails_ThrowsUnknown_AndStoresOne()
    {
        SkipUnless(
            Cap.CanFailAppendReadBack,
            "This backend cannot fail the read that follows a commit, because its append has no separate commit step.");
        var opened = await Backend.OpenEventStoreAsync(ContractStores.Isolated());
        var stream = StreamId.Parse("test:s1");
        opened.Hooks.DropNextCommitReply();
        opened.Hooks.FailNextReadBack();

        var ex = await Assert.ThrowsAsync<AppendOutcomeUnknownException>(() =>
            opened.Store.AppendAsync(stream, [ContractEvent.Tick()]));

        Assert.NotNull(ex.InnerException);
        Assert.Equal(1, opened.Hooks.CommitAttempts);
        Assert.Single(await opened.Store.ReadStreamAsync(stream));
    }

    [ContractFact]
    public async Task UnknownThenExpectedVersion_ThrowsConcurrencyException_AndStoresOne()
    {
        SkipUnless(
            Cap.CanFailAppendReadBack,
            "This backend cannot fail the read that follows a commit, because its append has no separate commit step.");
        var options = ContractStores.Isolated();
        var opened = await Backend.OpenEventStoreAsync(options);
        var stream = StreamId.Parse("test:s1");
        opened.Hooks.DropNextCommitReply();
        opened.Hooks.FailNextReadBack();
        await Assert.ThrowsAsync<AppendOutcomeUnknownException>(() =>
            opened.Store.AppendAsync(stream, [ContractEvent.Tick()]));

        var again = await Backend.OpenEventStoreAsync(options);
        await Assert.ThrowsAsync<ConcurrencyException>(() =>
            again.Store.AppendAsync(stream, [ContractEvent.Tick()], expectedVersion: 0));
        Assert.Single(await again.Store.ReadStreamAsync(stream));
    }

    [ContractFact]
    public async Task UnknownThenOwnTagCondition_ThrowsConcurrencyException_AndStoresOne()
    {
        SkipUnless(
            Cap.CanFailAppendReadBack,
            "This backend cannot fail the read that follows a commit, because its append has no separate commit step.");
        var options = ContractStores.Isolated(tenancy: Tenancy.Shared);
        var opened = await Backend.OpenEventStoreAsync(options);
        var tag = Tag.Create("order", Guid.NewGuid().ToString("N"));
        var condition = AppendCondition.FailIfMatches(Query.FromItems(QueryItem.ByTags(tag)).ForTenant("acme"));
        var metadata = new EventMetadata { TenantId = "acme" };
        opened.Hooks.DropNextCommitReply();
        opened.Hooks.FailNextReadBack();
        await Assert.ThrowsAsync<AppendOutcomeUnknownException>(() => opened.Store.AppendAsync(
            [new TaggedEvent(ContractEvent.Tick(), [tag])],
            condition,
            metadata));

        var again = await Backend.OpenEventStoreAsync(options);
        await Assert.ThrowsAsync<ConcurrencyException>(() => again.Store.AppendAsync(
            [new TaggedEvent(ContractEvent.Tick(), [tag])],
            condition,
            metadata));
        var matched = await again.Store.ReadByQueryAsync(Query.FromItems(QueryItem.ByTags(tag)).ForTenant("acme"));
        Assert.Single(matched.Events);
    }

    [ContractFact]
    public async Task UnknownThenNoVersionAndNoCondition_IsStoredAgain()
    {
        SkipUnless(
            Cap.CanFailAppendReadBack,
            "This backend cannot fail the read that follows a commit, because its append has no separate commit step.");
        var options = ContractStores.Isolated();
        var opened = await Backend.OpenEventStoreAsync(options);
        var stream = StreamId.Parse("test:s1");
        opened.Hooks.DropNextCommitReply();
        opened.Hooks.FailNextReadBack();
        await Assert.ThrowsAsync<AppendOutcomeUnknownException>(() =>
            opened.Store.AppendAsync(stream, [ContractEvent.Tick()]));

        var again = await Backend.OpenEventStoreAsync(options);
        await again.Store.AppendAsync(stream, [ContractEvent.Tick()]);
        Assert.Equal(2, (await again.Store.ReadStreamAsync(stream)).Count);
    }

    private static async Task<long> WaitForHeadAsync(IEventStore store, long expected, TimeSpan timeout)
    {
        var started = DateTime.UtcNow;
        long head = 0;
        while (DateTime.UtcNow - started < timeout)
        {
            head = await store.GetCurrentSequenceAsync();
            if (head == expected)
                return head;
            await Task.Delay(40);
        }

        return head;
    }

    private static async Task<string> WaitForLogAsync(
        ContractEventStore opened,
        Func<(LogLevel Level, string Message), bool> match,
        TimeSpan timeout)
    {
        var started = DateTime.UtcNow;
        while (DateTime.UtcNow - started < timeout)
        {
            await opened.Store.GetCurrentSequenceAsync();
            var found = opened.ReadLogEntries().FirstOrDefault(match);
            if (found.Message is not null)
                return found.Message;
            await Task.Delay(40);
        }

        return "";
    }
}
