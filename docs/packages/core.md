# LawnDart

Contracts and host core. Package id is `LawnDart`, not `LawnDart.Core`.
Every other package depends on this one.

Take it first. It does not include an event-store implementation.

## What you get

- `ICommand`, `IEvent`, `IState`
- `[EventTypeName]` event names, `WithEventTypes` / `EventTypeCatalog.Materialize`, and `WithUpcasters` / `IEventUpcaster<TTo, TFrom>`. See [Event schema versioning](../EVENT_SCHEMA_VERSIONING.md).
- `PublishEvents` declares which events leave a context through the outbox. `Translate` is the normal case. `Publish<T>()` sends an event that already lives in a contracts project. See [Outbox pattern](../OUTBOX_PATTERN.md).
- `EventMetadata` / `CommandMetadata` (`TraceId`, `SpanId`, correlation, causation). See [Metadata](../METADATA.md).
- `ICommandDispatcher` routes reactor/processor commands to `ICommandHandler<T>` (same `LawnDart.Messaging` namespace as `MessageContext`)
- `AggregateRoot<TState>`, `DcbEntity<TState>`, and their repository interfaces
- `IEventStore` is the typed session abstraction (`IEvent` in, `SequencedEvent` out)
- `IEventLog` is the durable log (`AppendEvent` in, `RecordedEvent` out). Third-party stores implement this. `IEventSerializer` is `ReadOnlyMemory<byte>`.
- Authorization attributes and `AuthorizationService`
- `AddLawnDart`, `AddBoundedContext`, `AddLawnDartAuthorization`
- `ITagFormat` and `LowercaseTagFormat`. `AddLawnDart` registers the format. `TagProvider` is an optional base for `ITagProvider`. See [Tagging](../TAGGING.md).
- Hosted pattern contracts (`IReactor`, `IEventProcessor`, `ITaskProcessor`)

Author Lightweight views as `ProjectionBase<TView>` plus scope attributes
(in `LawnDart.Projections.Lightweight`). Multi-stream views implement
`IMultiStreamEntityResolver`.

The shapes an event model compiles into are on the
[CES matrix](../CES_MATRIX.md).

## Registration

```csharp
services.AddLawnDart(o => o.Tenancy = Tenancy.Single);
services.AddBoundedContext("default")
    .WithEventTypes(typeof(SomeEvent).Assembly);
```

`AddBoundedContext` only starts the named context. Pair it with
`UseInMemory()` or `UseSqlServer(...)` from an EventSourcing package.
`WithEventTypes` is required. It materializes a scoped catalog (required
`[EventTypeName]`; one-arg is version 1 and implicitly current when it is
the only type for that event name). A host that skips it throws at startup.
In-memory GWT passes the same types to `BddTestContext.CreateInMemory`.

## Portable store contract

A third-party backend implements `IEventLog`. LawnDart ships the typed
`IEventStore` adapter over that log. `IEventStore` inherits `IStreamRegistry`.
Changing a method signature here breaks InMemory, SQL Server, and any
third-party store. `IEventStoreSubscriptions` is the portable push surface
for the session; the log has `IEventLogSubscriptions`.

**`IEventStore`**

- `ReadStreamAsync(StreamId streamId, long fromVersion = 0, long? toVersion = null, DateTime? toTimestamp = null, CancellationToken cancellationToken = default)`. `toTimestamp` filters `EventMetadata.Timestamp`.
- `ReadStreamEnumerableAsync(StreamId streamId, long fromVersion = 0, long? toVersion = null, DateTime? toTimestamp = null, CancellationToken cancellationToken = default)`. Same `toTimestamp` rule.
- `ReadByQueryAsync(Query query, long? fromSequencePosition = null, int? limit = null, long? toSequencePosition = null, DateTime? toTimestamp = null, CancellationToken cancellationToken = default)`. Same `toTimestamp` rule.
- `ReadByQueryStreamAsync(Query query, long? fromSequencePosition = null, long? toSequencePosition = null, DateTime? toTimestamp = null, CancellationToken cancellationToken = default)`. Same `toTimestamp` rule.
- `AppendAsync(StreamId streamId, IEnumerable<TaggedEvent> events, long? expectedVersion = null, EventMetadata? metadata = null, CancellationToken cancellationToken = default)`. Each `TaggedEvent` is one event and its own tags. An expected version on the dynamic consistency boundary stream throws `ArgumentException`. See [Versions and position](../DCB_PATTERNS.md#versions-and-position).
- `AppendAsync(IEnumerable<TaggedEvent> events, AppendCondition condition, EventMetadata? metadata = null, CancellationToken cancellationToken = default)`
- `GetCurrentSequenceAsync(CancellationToken cancellationToken = default)`
- `GetMaxSequencePositionAsync(Query query, long? fromSequencePosition = null, long? toSequencePosition = null, DateTime? toTimestamp = null, CancellationToken cancellationToken = default)`. Same `toTimestamp` rule.

`toTimestamp` filters `EventMetadata.Timestamp`. The in-memory, SQL Server, and Postgres stores leave that value as written. Put the business time on the event. The store assigns the commit time when the event is committed. In memory that is `CommitTimestamp` (`DateTime.UtcNow`). SQL Server and Postgres write `recorded_at`. Postgres cuts that instant to whole microseconds and reuses it for every retry of the same append. A read copies `recorded_at` to `CommitTimestamp`.

`TaggedEvent(IEvent Event, params IReadOnlyList<Tag> Tags)` is one event and the tags written on that event only. A repeated tag is kept once. For events with no tags, `EventStoreAppendExtensions` adds `AppendAsync(streamId, IEnumerable<IEvent> events, ...)` and `AppendAsync(IEnumerable<IEvent> events, condition, ...)`. They wrap each event in a `TaggedEvent` with no tags and call the interface.

**`IStreamRegistry`** (on every `IEventStore`)

- `GetStreamAsync(StreamId streamId, CancellationToken cancellationToken = default)`
- `GetStreamsByAggregateTypeAsync(string aggregateType, CancellationToken cancellationToken = default)`. Active streams. The order is undefined.
- `GetStreamsByTagAsync(Tag tag, CancellationToken cancellationToken = default)`. Active streams. The order is undefined.
- `EnumerateStreamIdsAsync(string? prefix = null, CancellationToken cancellationToken = default)`. Active stream ids, as `StreamId` values. The order is undefined.
- `ListStreamsAsync(StreamListFilter? filter = null, string? pageToken = null, int pageSize = 100, CancellationToken cancellationToken = default)`. One page of active streams, ordered by stream id, character by character. See [Stream IDs](../STREAM_IDS.md#stream-pages).
- `GetStreamsUpdatedAfterAsync(long afterSequencePosition, int? limit = null, CancellationToken cancellationToken = default)`
- `GetStreamCountAsync(string? prefix = null, CancellationToken cancellationToken = default)`

**`IEventStoreSubscriptions`**

- `Subscribe(string subscriberId, long fromSequence, EventSubscriptionFilter? filter = null, CancellationToken cancellationToken = default)`

`ISignalsNewEvents` is optional. In-memory and SQL Server implement it.
`NewEventsSignal` wakes same-process readers after a committed save.
The signal carries the newest global position and no events. Subscriptions,
the projection runner, and the outbox processor wait on that signal or their
poll interval.

`IEventStore` and `IEventLog` have the same members as 0.6.0-alpha.2.
`QueryResult.TypesResolved` and `EventLogQueryResult.TypesResolved`
default to true. An existing constructor call still compiles.

The Core package ships `PublicAPI.Shipped.txt`. Adding or removing a public
member fails the build (`RS0016` / `RS0017`) unless that file is updated.
See [Backend selection](../BACKEND_SELECTION.md).

## Related

- [Package map](README.md)
- [Analyzers](analyzers.md): optional `LDT*` schema-versioning diagnostics
- [DI Grammar](../DI_GRAMMAR.md)
- [Overview](../OVERVIEW.md)
