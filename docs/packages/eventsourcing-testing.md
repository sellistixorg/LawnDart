# LawnDart.EventSourcing.Testing

Abstract xUnit contract tests for an `IEventStore` and `IEventLog` implementation.
LawnDart's in-memory, SQL Server and Postgres stores run this same suite, so a
store that passes it behaves the way they do. The suite uses only public
LawnDart API, so a store outside this repository runs it the same way.

## What the suite checks

| Suite | What it covers |
|---|---|
| `EventStoreContractTests` | Stream appends and reads, expected versions, metadata, tenant checks |
| `EventLogContractTests` | Raw event log appends, reads and queries |
| `EventIdContractTests` | Stored event ids: a missing id is a new UUID version 7, a caller id is kept, and one id copied onto every event of an append gives distinct ids. Needs `ReadStoredEventIdsAsync` |
| `PerEventTagContractTests` | Each event keeps only its own tags, on stream appends, conditional appends, tag queries and log reads |
| `RepeatedTagContractTests` | A tag repeated on one event is stored once, in the order given |
| `TagContractTests` | The aggregate fallback tag format and the unknown tag warning |
| `DcbContractTests` | Dynamic Consistency Boundary appends with an append condition |
| `DcbEntityTagContractTests` | Dynamic Consistency Boundary entities write each event with its own tags |
| `DcbDecisionQueryContractTests` | A decision query loads and fences with OR across items. An event that matches two items is applied once. Two repository races overlap on one item |
| `DcbAppendRaceContractTests` | Conditional appends that start at the same moment: exactly one may win |
| `AggregateEventTagContractTests` | Aggregate saves write each event with its own tags |
| `RepositoryTenantContractTests` | Tenant tags and tenant checks through the repositories |
| `TenancyContractTests` | Tenancy modes (`Single`, `Shared`, `Isolated`), `SingleTenantId`, `Query.ForTenant`, and `Query.ForAllTenants` |
| `StreamRegistryContractTests` | The stream registry: stream metadata, aggregate types, tags, prefixes |
| `StreamListContractTests` | Stream listing: order, filters, page tokens |
| `SubscriptionContractTests` | Live subscriptions, when the store has them |
| `ReadHorizonContractTests` | The read horizon, when the store has one |
| `OutboxPublicationContractTests` | An append writes an outbox row only for a declared event. 11 tests. A store that does not write rows on append skips them |

## Run it against your store

Reference the package from your store's test project, next to `xunit` and
`Microsoft.NET.Test.Sdk`. The suites use xUnit v2.

Then write one small class that opens your store, and one class per suite.

```csharp
using LawnDart.EventSourcing.Testing;

public sealed class MyStoreBackend : IContractBackend
{
    public string Name => "my-store";

    public ContractCapabilities Capabilities { get; } = new()
    {
        StreamIdsCaseInsensitive = false,
        ParallelAppendCanConflict = true
    };

    public Task<ContractEventStore> OpenEventStoreAsync(
        ContractStoreOptions options,
        CancellationToken cancellationToken = default)
    {
        var store = new MyEventStore(
            database: options.SchemaName,
            tenancy: options.Tenancy,
            singleTenantId: options.SingleTenantId,
            session: options.CreateSession());

        return Task.FromResult(new ContractEventStore
        {
            SchemaName = options.SchemaName,
            Store = store,
            Log = store,
            Subscriptions = store,
            Signals = store
        });
    }
}

public sealed class MyStoreFixture
{
    public IContractBackend Backend { get; } = new MyStoreBackend();
}

[CollectionDefinition("MyStore")]
public sealed class MyStoreCollection : ICollectionFixture<MyStoreFixture>;

[Collection("MyStore")]
public sealed class MyStoreEventStoreTests(MyStoreFixture fixture)
    : EventStoreContractTests(fixture.Backend);

[Collection("MyStore")]
public sealed class MyStorePerEventTagTests(MyStoreFixture fixture)
    : PerEventTagContractTests(fixture.Backend);
```

Add one class like the last two for each suite in the table. Run them with
`dotnet test`.

## What your backend must do

- **Keep each test's data apart.** Each test asks for a new
  `ContractStoreOptions.SchemaName`. Use it as a schema, a database, a key
  prefix, or anything else that separates the data. Two opens with the same
  name should reach the same data when your store can do that.
- **Honor the options that apply.** `Tenancy`, `SingleTenantId`, `ValidateNames` and
  `EnableRegistry` change what the store accepts. If the store has live
  subscriptions, also honor `SubscriptionPollInterval`,
  `SubscriptionBatchSize` and `SubscriptionChannelCapacity`. If it can turn
  off the new-events signal when `PublishNewEventsSignal` is false, set
  `ContractCapabilities.CanTurnOffNewEventsSignal` so the poll-only test runs.
  Options for stores you do not have, such as the outbox, can be ignored.
  A store that writes a row on append sets `AppendWritesOutboxRows` and runs
  `OutboxPublicationContractTests`. When that store opens, call
  `ContractOutboxMaps.For`. With the outbox on and nothing declared, that call
  throws `PublishedEventMap.NothingDeclaredMessage`, which names the context
  and lists its event types. The in-memory, SQL Server, and Postgres stores
  run these 11 tests.
- **Know the test events.** When `options.CreateSession()` returns a session,
  give it to your store so it can read the suite's events back as types.
- **Return both views of one store.** `Store` is your `IEventStore` and `Log`
  is your `IEventLog`. Both must read and write the same data. Several tests
  write through one and read through the other, and expect the same tags.

`Subscriptions`, `Signals`, `SignalCounters`, `Hooks`,
`ReadStoredEventIdsAsync` and `MarkStreamArchivedAsync` are optional. Leave
one out and the tests that need it are reported as skipped, with the reason.
A skipped test is not a pass.

`ReadStoredEventIdsAsync` returns the event id your store wrote for each event,
in position order. It is the id your store keeps for the event, not the
`EventId` in the metadata JSON.

`SignalCounters` reports how many times the new-events signal fired and how
many readers wait on it. With it, the subscription tests also check that a
commit fires the signal once and that a failed append does not fire it.
Without it, those tests still check the signal position, and the one test
that has to wait for a parked reader is skipped.

## Capabilities

`ContractCapabilities` lists the real differences between stores, for example
whether stream ids ignore case or whether two parallel appends to one stream
can conflict. A test reads these values and checks the behavior your store
says it has. Check each value against your store. Most default to false. A few default
to true, such as `PreservesExactJsonText` and `StreamIdPrefixCaseInsensitive`.

## Skipped tests by store

A store skips a contract test when it does not have the capability that test needs. The reason in the table is the text the test reported. A class with no skipped test is one line. `python3 tools/check-contract-skips.py` fails when a row names a test that is not declared on that class, or a reason that no `SkipUnless` call contains.

Regenerate the tables with these three runs:

```bash
dotnet test tests/LawnDart.Backends.Contract.Tests -c Release --filter "FullyQualifiedName~InMemory&(Category=Contract|Category=Integration)&Category!=Benchmark&Category!=Pooler" --logger "trx;LogFileName=inmemory.trx" --results-directory /tmp/skips
dotnet test tests/LawnDart.Backends.Contract.Tests -c Release --filter "FullyQualifiedName~Sql&(Category=Contract|Category=Integration)&Category!=Benchmark&Category!=Pooler&FullyQualifiedName!~Postgres" --logger "trx;LogFileName=sql.trx" --results-directory /tmp/skips
dotnet test tests/LawnDart.Backends.Contract.Tests -c Release --filter "FullyQualifiedName~Postgres&(Category=Contract|Category=Integration)&Category!=Benchmark&Category!=Pooler" --logger "trx;LogFileName=postgres.trx" --results-directory /tmp/skips
```

### In-memory

| Test | Capability | Reason |
|---|---|---|
| InMemoryDcbAppendRaceContractTests.PausedAppend_AboveTagLockLimit_HoldsUpEveryAppend | CanPauseBeforeCommit && AppendLocksPerTag | This backend cannot pause before commit, or its appends do not lock one tag at a time. |
| InMemoryDcbAppendRaceContractTests.PausedAppend_DoesNotHoldUpAppendOnOtherTags | CanPauseBeforeCommit && AppendLocksPerTag | This backend cannot pause before commit, or its appends do not lock one tag at a time. |
| InMemoryDcbAppendRaceContractTests.PausedAppend_HoldsUpTypesOnlyChecker_ThenCheckerSeesIt | CanPauseBeforeCommit && AppendLocksPerTag | This backend cannot pause before commit, or its appends do not lock one tag at a time. |
| InMemoryEventStoreContractTests.AppendAsync_ParallelAppendsToOneStream_DuplicateKeyIsConcurrencyException | ParallelAppendCanConflict | This backend runs one append to a stream at a time, so a parallel append does not hit a duplicate version. |
| InMemoryEventStoreContractTests.StaleTypeCache_RefreshesAndSeesTheNewToken | SecondInstanceSeesCommittedEvents | This backend keeps events in the store instance, so a second instance does not see them and there is no event-name cache to refresh. |
| InMemoryInboxContractTests.A_new_store_instance_sees_prior_marks | InboxMarksSurviveASecondInstance | A second inbox object on this backend does not see marks from the first. |
| InMemoryInboxContractTests.PurgeExpired_RemovesOnlyExpiredRows | CanPurgeExpiredInboxRows | This backend drops an expired mark on read and has no purge call. |
| InMemoryInboxContractTests.Reactor_stores_the_scoped_consumer_key | ExposesStoredInboxKey | This backend does not expose the stored inbox key. |
| InMemoryReadHorizonContractTests.CommitAttemptedThenFailed_IsNotRetried | CanFailCommit | This backend cannot fail a commit, because its append has no separate commit step. |
| InMemoryReadHorizonContractTests.CommitFailed_ThenTheSameAppend_IsStoredOnce | CanFailCommit | This backend cannot fail a commit, because its append has no separate commit step. |
| InMemoryReadHorizonContractTests.HeldAppend_LongerThanGrace_IsSkippedWithAWarning_SnapshotOff | HasReadHorizon && CanPauseBeforeCommit | This backend's append commits in the same call and has no read horizon. |
| InMemoryReadHorizonContractTests.HeldAppend_LongerThanGrace_IsSkippedWithAWarning_SnapshotOn | HasReadHorizon && CanPauseBeforeCommit | This backend's append commits in the same call and has no read horizon. |
| InMemoryReadHorizonContractTests.HeldAppend_ShorterThanGrace_IsReadInOrder | HasReadHorizon && CanPauseBeforeCommit | This backend's append commits in the same call and has no read horizon. |
| InMemoryReadHorizonContractTests.HeldAppend_WaitForever_IsReadInOrder | HasReadHorizon && CanPauseBeforeCommit | This backend's append commits in the same call and has no read horizon. |
| InMemoryReadHorizonContractTests.LostCommitReply_ReturnsTheLandedAppend_AndDoesNotRetry | CanDropCommitReply | This backend cannot drop a commit reply, because its append has no separate commit step. |
| InMemoryReadHorizonContractTests.LostReply_WhenReadBackFails_ThrowsUnknown_AndStoresOne | CanFailAppendReadBack | This backend cannot fail the read that follows a commit, because its append has no separate commit step. |
| InMemoryReadHorizonContractTests.OpenAppend_DoesNotLetALaterCommitSkipIt_SnapshotOff | HasReadHorizon && CanPauseBeforeCommit | This backend's append commits in the same call and has no read horizon. |
| InMemoryReadHorizonContractTests.OpenAppend_DoesNotLetALaterCommitSkipIt_SnapshotOn | HasReadHorizon && CanPauseBeforeCommit | This backend's append commits in the same call and has no read horizon. |
| InMemoryReadHorizonContractTests.PausedAppend_KillConnection_NextAppendStillCommits | CanPauseBeforeCommit && CanKillConnection | This backend cannot kill a connection, because its append does not hold one. |
| InMemoryReadHorizonContractTests.UnknownThenExpectedVersion_ThrowsConcurrencyException_AndStoresOne | CanFailAppendReadBack | This backend cannot fail the read that follows a commit, because its append has no separate commit step. |
| InMemoryReadHorizonContractTests.UnknownThenNoVersionAndNoCondition_IsStoredAgain | CanFailAppendReadBack | This backend cannot fail the read that follows a commit, because its append has no separate commit step. |
| InMemoryReadHorizonContractTests.UnknownThenOwnTagCondition_ThrowsConcurrencyException_AndStoresOne | CanFailAppendReadBack | This backend cannot fail the read that follows a commit, because its append has no separate commit step. |
| InMemorySnapshotContractTests.CorruptSnapshot_FallsBackToFullReplay | CanCorruptDcbSnapshot | This backend does not expose the stored snapshot bytes to replace. |
| InMemorySubscriptionContractTests.FailedSubscription_CompletesWithSubscriptionFailedException | CanBreakLiveReads | This backend has no table to rename while a subscription is reading. |
| InMemorySubscriptionContractTests.Signal_IsRaisedOnlyAfterCommit | CanPauseBeforeCommit | This backend's append commits before the call returns, so there is no moment to pause before commit. |

InMemoryAggregateEventTagContractTests skips nothing.
InMemoryBackendSwapContractTests skips nothing.
InMemoryCheckpointStoreContractTests skips nothing.
InMemoryDcbContractTests skips nothing.
InMemoryDcbDecisionQueryContractTests skips nothing.
InMemoryDcbEntityTagContractTests skips nothing.
InMemoryDcbStreamContractTests skips nothing.
InMemoryEventIdContractTests skips nothing.
InMemoryEventLogContractTests skips nothing.
InMemoryOutboxContractTests skips nothing.
InMemoryOutboxPublicationContractTests skips nothing.
InMemoryPerEventTagContractTests skips nothing.
InMemoryProjectionHostContractTests skips nothing.
InMemoryReactorOutboxDeliveryContractTests skips nothing.
InMemoryRepeatedTagContractTests skips nothing.
InMemoryRepositoryTenantContractTests skips nothing.
InMemoryStreamListContractTests skips nothing.
InMemoryStreamRegistryContractTests skips nothing.
InMemoryTagContractTests skips nothing.
InMemoryTenancyContractTests skips nothing.
InMemoryViewStoreContractTests skips nothing.

### SQL Server

| Test | Capability | Reason |
|---|---|---|
| SqlServerEventStoreContractTests.AppendAsync_ParallelAppendsToOneStream_DuplicateKeyIsConcurrencyException | ParallelAppendCanConflict | This backend runs one append to a stream at a time, so a parallel append does not hit a duplicate version. |

SqlLibraryHostTests skips nothing.
SqlProjectionLeaderTests skips nothing.
SqlProjectionRestartTests skips nothing.
SqlServerAggregateEventTagContractTests skips nothing.
SqlServerAppendOutcomeTests skips nothing.
SqlServerBackendSwapContractTests skips nothing.
SqlServerCheckpointStoreContractTests skips nothing.
SqlServerDcbAppendRaceContractTests skips nothing.
SqlServerDcbContractTests skips nothing.
SqlServerDcbDecisionQueryContractTests skips nothing.
SqlServerDcbEntityTagContractTests skips nothing.
SqlServerDcbStreamContractTests skips nothing.
SqlServerEventIdContractTests skips nothing.
SqlServerEventLogContractTests skips nothing.
SqlServerEventNameTableContractTests skips nothing.
SqlServerInboxContractTests skips nothing.
SqlServerLayoutChangeTests skips nothing.
SqlServerOutboxContractTests skips nothing.
SqlServerOutboxLayoutChangeTests skips nothing.
SqlServerOutboxPublicationContractTests skips nothing.
SqlServerPerEventTagContractTests skips nothing.
SqlServerPositionRangeTests skips nothing.
SqlServerProjectionHostContractTests skips nothing.
SqlServerReactorOutboxDeliveryContractTests skips nothing.
SqlServerReadHorizonContractTests skips nothing.
SqlServerRepeatedTagContractTests skips nothing.
SqlServerRepositoryTenantContractTests skips nothing.
SqlServerSchemaCheckTests skips nothing.
SqlServerSnapshotContractTests skips nothing.
SqlServerStreamListContractTests skips nothing.
SqlServerStreamRegistryContractTests skips nothing.
SqlServerStreamTagTableContractTests skips nothing.
SqlServerSubscriptionContractTests skips nothing.
SqlServerTagContractTests skips nothing.
SqlServerTenancyContractTests skips nothing.
SqlServerViewStoreContractTests skips nothing.

### Postgres

PostgresAggregateEventTagContractTests skips nothing.
PostgresAppendClosureTests skips nothing.
PostgresBackendSwapContractTests skips nothing.
PostgresCheckpointStoreContractTests skips nothing.
PostgresDcbAppendRaceContractTests skips nothing.
PostgresDcbContractTests skips nothing.
PostgresDcbDecisionQueryContractTests skips nothing.
PostgresDcbEntityTagContractTests skips nothing.
PostgresDcbStreamContractTests skips nothing.
PostgresEventIdContractTests skips nothing.
PostgresEventLogContractTests skips nothing.
PostgresEventNameTableContractTests skips nothing.
PostgresEventStoreContractTests skips nothing.
PostgresInboxContractTests skips nothing.
PostgresKeyTests skips nothing.
PostgresLayoutChangeTests skips nothing.
PostgresLibraryHostTests skips nothing.
PostgresOutboxContractTests skips nothing.
PostgresOutboxInboxTests skips nothing.
PostgresOutboxLayoutChangeTests skips nothing.
PostgresOutboxPublicationContractTests skips nothing.
PostgresPerEventTagContractTests skips nothing.
PostgresPhase1Tests skips nothing.
PostgresPollOnlySubscriptionContractTests skips nothing.
PostgresPositionRangeTests skips nothing.
PostgresProjectionHostContractTests skips nothing.
PostgresProjectionPhase3Tests skips nothing.
PostgresProjectionRecoveryTests skips nothing.
PostgresProjectionRestartTests skips nothing.
PostgresProjectionRunnerRestartTests skips nothing.
PostgresReactorOutboxDeliveryContractTests skips nothing.
PostgresReadHorizonContractTests skips nothing.
PostgresRepeatedAppendTests skips nothing.
PostgresRepeatedTagContractTests skips nothing.
PostgresRepositoryTenantContractTests skips nothing.
PostgresSchemaCheckTests skips nothing.
PostgresSnapshotContractTests skips nothing.
PostgresSnapshotKeyTests skips nothing.
PostgresStreamListContractTests skips nothing.
PostgresStreamRegistryContractTests skips nothing.
PostgresStreamTagTableContractTests skips nothing.
PostgresStreamTagTests skips nothing.
PostgresSubscriptionContractTests skips nothing.
PostgresSubscriptionTests skips nothing.
PostgresTagContractTests skips nothing.
PostgresTagIdTests skips nothing.
PostgresTenancyContractTests skips nothing.
PostgresViewStoreContractTests skips nothing.


## Related

- [Package map](README.md)
- [EventSourcing](eventsourcing.md)
- [Backend differences](../BACKEND_DIFFERENCES.md)
- [Tagging](../TAGGING.md)
