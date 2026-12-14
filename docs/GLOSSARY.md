# Glossary

Terms used across LawnDart docs. Avoid inventing a second vocabulary.

## Intentional verb differences

Aggregate and DCB paths use different verbs on purpose. The names are
stable. They are not a pending rename.

| Concept | Aggregate / broker | DCB | Why they differ |
|---|---|---|---|
| Record a pending event | `Apply(event)` | `Emit(event, tags)` | `Emit` attaches the tags for that event only: what it is about. `Apply` is stream-scoped and has no tags. |
| Fold an event into state | `ApplyEventToState` | `ApplyEventToState` | Same name on both bases. |
| Author command logic | `Handle(TCommand)` | `Handle(TCommand)` | Same authoring. `HandleAsync<TCommand>` is obsolete. |
| Persist and dispatch | `IAggregateRepository.HandleCommandAsync` | `IDcbRepository.HandleCommandAsync` | Repository verb. Not the same as entity `Handle`. |
| App-facing handler | `ICommandHandler<T>.HandleAsync` | same | Handler interface; not renamed. |
| Reaction | `IReactor<TEvent>.ReactAsync(evt, MessageContext, ct)` | `IDcbReactor.ReactAsync(evt, EventMetadata, ct)` | Broker transport vs in-process tag/metadata. `IDcbReactor` is for in-service workflows without a broker. |
| Projection | `ProjectionBase<TView>` (Lightweight) | `DcbProjector.ProjectEventAsync` | Different hosts. See **IProjector**. |

## A

**Aggregate Root**  
A class extending `AggregateRoot<TState>` that handles commands, applies events, and
rebuilds state. The Command → Event pattern.

**AppendCondition**  
A write-time fence for DCB appends. `FailIfMatches` fails the append when an
event matches the query. `After` ignores events at or before that sequence
position. A null `After` checks every event. A match throws `ConcurrencyException`.
See [Versions and position](DCB_PATTERNS.md#versions-and-position).

**AuthorizationContext**  
User roles, permission claims, and entitlements used by `AuthorizationService`.

**AppendEvent**  
Caller-supplied log record: event name, schema version, payload-format
number (`CodecId`), payload bytes, UTF-8 JSON metadata bytes, tags. No
store-assigned sequence, stream version, or commit timestamp.

## B

**Bounded context**  
A named dependency injection slice (`AddBoundedContext("orders")`) with its own keyed event store
and optional projections. Not the same as multi-tenancy.

The name starts with a letter or digit. Then letters, digits, `.`, `_`, or `-`, up to 63 characters. The spelling is kept. Uniqueness ignores case. The default context is `default`. `Default` is rejected. `LawnDartOptions.ValidateNames` (default true) turns the format check off. See [Stream IDs](STREAM_IDS.md).

`AddSqlProjectionStores` (package `LawnDart.Projections.Lightweight.SqlServer`) uses schema `lawndart` for the default context and the context name otherwise. Pass `schemaName` to choose a different schema, including `dbo`.

## C

**Catalog token**  
Stable kebab-case **event name** stored for an event type (`[EventTypeName]`).
Required on every concrete `IEvent` that is written. The name does not change
when the payload shape versions (`SchemaVersion` on the stored record). The
.NET type's `FullName` is not stored. `GetName` returns the event name, not
`author-registered.v2`.

`WithEventTypes` is mandatory. It calls `EventTypeCatalog.Materialize` and
registers that catalog on the bounded context. The catalog does not change.
A host that skips it throws at startup. Resolve-on-read is `(token, SchemaVersion)`
to the .NET type. One-arg `[EventTypeName("token")]` is version 1 and implicitly
current when it is the only type for that event name. An event name with two or more
types needs exactly one `current: true`. Duplicate `(token, version)` or two
currents throw when the catalog is built. An event name that is not in the
catalog makes the typed read throw. Register the event name with `WithEventTypes`.
The current .NET type keeps the domain name. Historical is
`AuthorRegisteredV1`. Historical versions reach current through
`IEventUpcaster<TTo, TFrom>` registered with `WithUpcasters`. Optional
`LawnDart.Analyzers` reports `LDT001` to `LDT003` for the same rules at
compile time. Warmup is the runtime authority. See
[Event schema versioning](EVENT_SCHEMA_VERSIONING.md).

See **Event log** / **Event store**.

**Checkpoint**  
Last processed event position for a projector. InMemory or SQL Server.

**Command**  
Intent to change the future. `ICommand` with a `Guid Id` idempotency key.
Commands can be rejected; events cannot. Correlation, causation, and W3C
trace are not command payload fields.

**ConcurrencyException**  
Expected stream version or DCB `AppendCondition` was not satisfied.

**Correlation / causation**  
Envelope fields. `CausationId` is the immediate parent (defaults to
`command.Id` on `HandleCommandAsync` when unset). `CorrelationId` is the
saga / W3C trace id. It is not a copy of causation.

## D

**DCB (Dynamic Consistency Boundary)**  
A decision loads a query and appends under that query. Items combine
with OR. Inside one item, tags combine with AND and event types combine
with OR.
See [DCB_PATTERNS.md](DCB_PATTERNS.md).

**DcbEntity**  
Base type for a dynamic consistency boundary decision
(`DcbEntity` / `DcbEntity<TState>`). It holds the query it was loaded
with (`DecisionQuery`).

**Delegation**
Command → Command. Planned for a later release. No public type until a host exists.

**Downstream Activity**
Command → State. Planned for a later release. No public type until a host exists.

## E

**Envelope**  
`EventMetadata` / `CommandMetadata` / `MessageContext` on the typed session.
Source of truth for event id, the event time on `Timestamp`, commit time, correlation,
causation, `TraceId`, `SpanId`, and tenant. `SchemaName` is the event name.
The durable log does not carry `EventMetadata`; see **AppendEvent**.
How-to: [Metadata](METADATA.md).

**Event**  
Immutable fact. `IEvent` with `Id` and `Timestamp` first, plus
`[EventTypeName]`.

### Event clocks

Three times on the envelope. Keep them apart:
- **Event time:** `IEvent.Timestamp`, copied to `EventMetadata.Timestamp` by enrich. The in-memory, SQL Server, and Postgres stores leave that value as written. `IEventStore.toTimestamp` and time-travel use it. Put the business time on the event.
- **Commit time:** the store assigns this when the event is committed. In memory, `RecordedEvent.CommitTimestamp` is `DateTime.UtcNow`. SQL Server and Postgres store it in `recorded_at`. Postgres cuts that instant to whole microseconds and reuses it for every retry of the same append. A read copies `recorded_at` to `RecordedEvent.CommitTimestamp`. The session copies it to `EventMetadata.CommitTimestamp`. `IEventLog` may filter `toCommitTimestamp`.
- **Trace:** `TraceId` / `SpanId` (W3C hex). The Activity clock is not stored as a third `DateTime`.

**Event log**  
`IEventLog`: the log keeps records and does not know .NET types. Append
`AppendEvent`, read `RecordedEvent`. Event name, `SchemaVersion`,
payload-format number `CodecId`, payload bytes, metadata JSON bytes, tags,
stream id/version, global sequence, commit timestamp. Third-party stores
implement this. A process that has not registered the event .NET types still
appends, filters, and copies records here. A typed read (`EventSession` /
`IEventStore`) throws when the event name is not in this process's catalog.
Deploy the missing type. It does not invent a stand-in event.

**Event store**  
`IEventStore`: typed application session over a log. Append/read `IEvent` /
`SequencedEvent`. The stream registry and live subscriptions turn stored
records into events in the session. Unchanged for handlers and aggregates.

**Event Generator**
State → Event. Planned for a later release. No public type until a host exists.

**Event Processing**  
Event → Event. Transform or enrich events without a command.

**Eventhesis**  
A separate, complementary product. It can output models (slice JSON) you
can use as specs for building with LawnDart. It does not generate LawnDart
code. See [EVENTHESIS.md](EVENTHESIS.md).

## I

**IProjector**  
Public Event to State interface (`ProjectAsync`). Lightweight does not call
it. Author `ProjectionBase<TView>`.

**IRawEvent**  
`IEvent` that already has an event name and payload bytes. LawnDart's type is
`RawRecordedEvent`. Use **Event log** when this process does not have the
.NET type.

**InMemory**  
Process-local log (`IEventLog`) plus typed session (`IEventStore`). Serializes
on append. A read returns a new instance. The store keeps records, not a
live object heap. Zero infrastructure. Default for Academy and tests.

## L

**Lightweight projections**  
In-process projection host (`LawnDart.Projections.Lightweight`). SQL Server view and checkpoint stores are in `LawnDart.Projections.Lightweight.SqlServer`. Postgres view and checkpoint stores are in `LawnDart.Projections.Lightweight.Postgres`.

## M

**MessageContext**  
Inbound transport envelope (HTTP, messaging). `ContextAwareCommandDispatcher`
publishes it on `AmbientMessageContext` and continues `traceparent` before
`HandleAsync`. See [Metadata](METADATA.md).

## N

**Nine common patterns**
The command-event-state matrix. Five cells are hosted; four are planned
for a later release (no public type until a host exists). See the
[CES matrix](CES_MATRIX.md).

## O

**Outbox**  
An append writes a row for each event the context declares with `PublishEvents`.
`Translate` is the normal case. `Publish<T>()` sends an event that already
lives in a contracts project. SQL Server and Postgres write that row in the
append transaction. The in-memory store records it in the process when
`EnableOutbox` is true. The publisher sends the row to a transport. See
[Outbox pattern](OUTBOX_PATTERN.md).

## P

**Projection**  
Event → State. Incremental read model.

## R

**Reaction**  
Event → Command. Broker path: `IReactor<TEvent>` (`MessageContext`). DCB
in-process path: `IDcbReactor` (`EventMetadata`). Not the same contract.
See **Intentional verb differences**.

**RawRecordedEvent**  
LawnDart's `IRawEvent`: a `RecordedEvent` viewed as an `IEvent` so typed
helpers can read the stored event name. Use the event log when a typed read
cannot decode the record. It is not a catalog type.

**RecordedEvent**  
`AppendEvent` fields plus store-assigned stream id, stream version, global
sequence, and commit timestamp. Tags as stored.

## S

**Sequence position**  
The store-assigned global position of an event (`RecordedEvent.SequencePosition`,
`SequencedEvent.SequencePosition`). It orders events, fences a DCB append
(`AppendCondition.After`), and resumes a read or a subscription. On a dynamic
consistency boundary event, rely on this value. The stream version only
increases, is not a count, and has gaps.

**SchemaVersion**  
Integer on the stored record (`AppendEvent` / `RecordedEvent` / SQL column).
Identifies which .NET type for an event name to deserialize. The typed session
stamps it from the current .NET type on
append. `EventMetadata.SchemaVersion` is a compatibility mirror written
by the session when it appends and when it reads. The stored record is
authority. A constructed record with `0` becomes `1`. SQL columns have no
default. An older table throws and names drop-and-recreate. The catalog
resolves `(token, SchemaVersion)`. The token stays the event name.
See [Event schema versioning](EVENT_SCHEMA_VERSIONING.md)
(including [deploy](EVENT_SCHEMA_VERSIONING.md#deploy)).

**SQL Server**  
Durable event store and projection store.

**State**  
Present view: aggregate state, DCB state, or a projection read model.

**State Transformation**
State → State. Planned for a later release. No public type until a host exists.

**Stream ID**  
Identity of an event stream. See [STREAM_IDS.md](STREAM_IDS.md).

## T

**Tag**  
Exact string stored on an event. DCB loads, append fences, and later
search use it as a key. Build it with the context `ITagFormat`. See
[TAGGING.md](TAGGING.md).

**Task Processing**  
State → Command. `ITaskProcessor` polls read models and emits commands.

**Tenant context**  
Optional `ITenantContextProvider` for metadata on events and stream IDs.
A tenant id uses the character rule in `LawnDartNames`. `default` in any casing is reserved.
An empty string is rejected. A colon is rejected even when `LawnDartOptions.ValidateNames` is false.
Set `ValidateNames` to false to keep an existing tenant id of `default`.
See [Metadata](METADATA.md) and [Tenancy](TENANCY.md).

## V

**Version**  
`RecordedEvent.StreamVersion` and `SequencedEvent.Version`. On an ordinary
stream it is the stream's own count, starting at 1. On the dynamic consistency
boundary stream, versions only increase. They are not a count and they have
gaps. The stores currently set that version to the event's sequence position.
See [Versions and position](DCB_PATTERNS.md#versions-and-position).
