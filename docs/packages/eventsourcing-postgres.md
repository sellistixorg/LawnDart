# LawnDart.EventSourcing.Postgres

Postgres implementation of `IEventLog` plus the typed `IEventStore` session.
Same repositories and domain types as InMemory. The log stores records
(event name, schema version, payload-format number, payload, metadata JSON).
The session serializes on append and reads them back into objects.

Postgres 15 or newer. Npgsql 10.

## Registration

```csharp
services.AddLawnDart(o => o.Tenancy = Tenancy.Single);
services.AddBoundedContext("default")
    .UsePostgres(o =>
    {
        o.ConnectionString = connectionString;
        o.Tenancy = Tenancy.Single;
    });
```

`UsePostgres` copies `Tenancy`, `SingleTenantId`, and `ValidateNames` from `LawnDartOptions` onto
`PostgresEventStoreOptions` before your callback runs. The
callback can change it.

Keyed `IEventStore`, `IEventLog`, `IStreamRegistry`,
`IEventStoreSubscriptions`, `IAggregateRepository`, and `IDcbRepository`
use the bounded context name. The context named `default` also gets unkeyed
aliases.

Call `InitializeSchemaAsync` on `PostgresEventStore` before the first append.
Run that call from a deploy or admin step. Normal app startup does not run
it. The call creates the schema if it is missing. A second call with the same
position range settings succeeds. A call with ranges turned the other way or
a different `PartitionSize` is rejected. To change the layout and keep the
events, see
[Changing the layout of an existing store](#changing-the-layout-of-an-existing-store).
The call also creates the next two empty position ranges. An unknown format number in `schema_info`
is rejected the same way. The same call records each event name from the
context catalog in `event_types`. A name that is already there is left as
it is. Two calls at the same time still leave one row per name.

A read that asks for several event names returns the events whose names
are already recorded. A name that is not recorded matches no rows.
`TypesResolved` is false when any requested name is still absent. Events
up to the last one returned are delivered. The position does not move past
them to the current end until every requested name is stored. A projection
reads the range again on the next poll.

At startup, call `VerifySchemaAsync`. It reads the stamp and the objects.
It does not create or change them. `ThrowIfMismatch` throws when they do
not match. The outbox writer and the snapshot store have the same call. See
[Schema initialization](../SCHEMA_INITIALIZATION.md).

`ConnectionString` is the app connection. A pooled connection is fine.
`ListenConnectionString` is the wake-up listener. Point it at Postgres
directly, or at a session pooler, when the app connection goes through a
transaction pooler. `MigrationConnectionString` creates and upgrades tables.
Point that one at Postgres directly. Which string goes where, and what the
pooler warning means, is in [Postgres hosting](../POSTGRES_HOSTING.md).

## Changing the layout of an existing store

`PositionPartitioning` and `PartitionSize` are fixed when the store is
first set up. Changing them on the app does not change the database.
Initialize and verify refuse the old layout and name
`docs/POSITION_RANGES.md`.

A Postgres table cannot become partitioned, or stop being partitioned, in
place. Copy the rows into a new schema or a new database and keep
`global_position` and the ids. Use a new schema name. Do not rename the
old schema. The wake-up channel is named from the schema, so listeners on
the old schema do not wake for the new one. Stop writers and drain the
outbox first. Checkpoints keep working when positions are kept.
`RebuildAsync` is the fallback when they are not. Snapshots can be left
empty.

The statements are in
[Changing the layout of an existing store](../POSITION_RANGES.md#changing-the-layout-of-an-existing-store).

## Schema

Tables live in `SchemaName`. `UsePostgres` sets that to `lawndart` for the
`default` context and to the context name for every other context. The
callback can change it. The name `public` is rejected.

`events` and `event_tags` are split into ranges of global position, one table
per range. `PartitionSize` sets the range size; the default is 100,000,000
positions, and it must be from 10,000 to 10^15. `PositionPartitioning` turns
ranges on or off; when it is null, ranges are on. `Tenancy.Isolated` is refused
at startup in this release. Both are chosen when the schema is created. The
store adds new ranges ahead of the newest position by itself, as long as the app
login has the grants in [Position ranges](../POSITION_RANGES.md#grants-for-the-app-role).
`EnsurePartitionsAsync` does the same on demand. A stream read looks in every
range, so many small ranges cost more per read. On a direct or session-pooled
app connection, the store prepares the stream read and tag read commands so
Postgres can reuse the plan. It does not prepare them when the app connection
looks like a transaction pooler. Leave `PrepareReadCommands` unset to keep
that detection. Set it to `false` when the app connection goes through a
pooler that shares a connection between transactions, including one the
detection misses. Set it to `true` when the connection is direct, or a
session pooler that keeps the connection, and the detection would skip the
prepared statement. The tenant key and the range
layout are in [Position ranges](../POSITION_RANGES.md).
These ranges are only a storage layout. They are not the projection work split
by partition hash (`PartitionFilter`, `QueryItem.ForPartition`,
`ConsistentHashPartitioningService`).
Event ids are not unique, and stream ids match exactly, including case. See
[Backend differences](../BACKEND_DIFFERENCES.md).

A stream id with three or more colon-separated parts stores the first part
as the tenant key. Any other stream id stores the tenant key `default`.
The public stream metadata still reads the tenant from the stream id, so a
stream without a tenant prefix does not report `default`.

`Tenancy.Shared` (the default) rejects a missing tenant before that
key is chosen, and requires `Query.ForTenant(...)` or `Query.ForAllTenants(...)`
on queries. `Tenancy.Single` accepts `{type}:{id}` streams when `SingleTenantId` is null,
or `{tenant}:{type}:{id}` streams matching `SingleTenantId` when it is set.
`Tenancy.Isolated` is refused at startup. An empty tenant id is rejected. The table also rejects an
empty tenant id. `default` in any casing is reserved unless `ValidateNames`
is false. The in-memory and SQL Server stores use this same rule. The obsolete
`RequireTenantId` property remains as an alias (`true` maps to `Shared`, `false` to `Single`).

Stream ids and tags use the `C` collation. `acme:Order:1` and `acme:order:1`
are different streams. Tags compare the same way.

`ListStreamsAsync` returns active streams ordered by stream id. A prefix
with three or more colon-separated parts, and a non-empty first part, limits
the read to that tenant. A shorter prefix can match more than one tenant.
Prefix match is exact, including case. Stream lists and stream counts
include rows whose status is `Active`.

Each stream has a whole-number `stream_key`. The unique key on `streams` is
`(tenant_key, stream_id)`. The aggregate type index is
`(aggregate_type, stream_id)`. Stream tags for the page live in
`stream_tags` (`tag_id`, `stream_key`). The primary key is those two
columns, and `ix_stream_tags_stream` on (`stream_key`, `tag_id`) serves a
stream's own tags. `append_to_stream` writes those rows. There is no trigger on
`streams` and no `tags` column on that table. `GetStreamsUpdatedAfterAsync`
reads from events by position.

Each tag text is stored once per tenant in `tags` (`tag_id`, `tenant_key`,
`tag`), with a unique key on (`tag`, `tenant_key`). The same tag in two
tenants has two ids. `event_tags` stores (`tag_id`, `global_position`,
`event_type_id`), with the primary key (`tag_id`, `global_position`) and the
event type as an included column. `ix_event_tags_type` on (`tag_id`,
`event_type_id`, `global_position`) serves tag and type reads. `events.tags` still holds the tag text,
so reads return the tags as written. A tag read or a condition looks up the
tag ids first. A tag with no id has no events, so a query whose items all
name such a tag returns nothing without reading `event_tags`. The store keeps
up to 100,000 tag ids in memory, dropping the oldest first. It adds an id
only after a read finds it or an append that wrote it commits. An id passed
to `append_to_stream` is checked against `tags`: the row must exist, belong
to the same tenant, and hold the same text. An id that fails the check is
looked up again by text. A read across tenants also keeps every tenant's ids
for a tag text, up to 10,000 texts. Each such read counts the `tags` rows for
its texts in the same statement. When the count is higher than the ids it
used, because another tenant added the tag since, it looks the texts up and
reads again.

Event ids are not unique. The same event id on two streams is two rows. The
expected version on a stream append and the condition on a dynamic consistency
boundary append are what stop a repeat. An unconditional append retried after
a lost reply can be saved twice. Use an expected version or a condition to make
retries safe. See [Position ranges](../POSITION_RANGES.md#event-ids-and-retried-appends).
With the outbox on, a repeated event id is still two rows. The outbox primary
key is the position. See [Outbox](#outbox).

One sequence, `event_position`, numbers every event in the schema. A losing
version check does not take a number.

## Payloads

Payload-format number 1 (JSON) is stored as jsonb. Spacing and key order can
change. The decoded event is the same. A JSON payload that contains a null
character, or that jsonb cannot store, is stored as bytes and comes back
unchanged. Any other payload-format number is stored as bytes.

Metadata is jsonb. Outbox payload is the original bytes. Snapshot state
is bytes. See [Snapshots](#snapshots) and [Outbox](#outbox).

## Append

One function call writes the stream row, the events, and the tags. A tag
the tenant has not used before is added to `tags` in the same call. The
version check runs before any sequence number is taken. A new stream's first
event is version 1. A dynamic consistency boundary event's version is its
global position. Those versions only increase. They are not a count and they
have gaps. See [Versions and position](../DCB_PATTERNS.md#versions-and-position).
Pass `expectedVersion: -1` to require a new ordinary stream. An expected
version on the dynamic consistency boundary stream throws `ArgumentException`. After a result row from
that statement has been read, the store does not send it again. A
cancellation after that point is handled the same way. If a later read
cannot tell whether the rows were saved, the call throws
`AppendOutcomeUnknownException` in `LawnDart.EventStore`. Read the stream, or run the append condition's query, before sending the append again.

A closed connection is judged by what the store can see. When it can tell
the append was not saved, it drops that connection and tries the append
once. It logs one warning. The try uses the same cancellation token. When
it cannot tell, it reads the event ids on that stream. If every event
is stored there under the same event name, the call returns them. If the
read still cannot tell, the call throws
`AppendOutcomeUnknownException` in `LawnDart.EventStore`. Read the stream, or run the append condition's query, before sending the append again. A version conflict, a condition failure, a constraint failure, and a
rejected login are reported as those errors when the events are not stored.

A normal append takes a shared lock per tag, plus one shared lock for the
store. A dynamic consistency boundary append takes an exclusive lock on each
tag in its condition, and the same shared locks on the tags it writes.
If any condition item has no tags, that append takes the exclusive store
lock as well, so a type check is covered even when another item names a tag.
More than 64 distinct tags on one append uses the exclusive store lock
instead of one lock per tag. Two different tags that hash to the same key
only wait. They do not write the wrong row.

The caught-up sequence stays behind an unfinished append. `GetCurrentSequenceAsync`
does not move past that hole while the writer is still open.
`ReadHorizonGracePeriod` (default 30 seconds) is how long readers wait. After
that they move to the highest committed sequence and log a warning. The
warning names the session and how long the write has been open. A row that
commits below a head that already moved past it is logged as an error.
`Timeout.InfiniteTimeSpan` waits until the write ends.

## Subscriptions

`Subscribe` returns one continuous read. Catch-up and later events are the
same stream. The caller keeps the resume position.

Each read asks for one page (`SubscriptionBatchSize`, default 500) and stops
at the caught-up sequence. The scan cursor then moves to the highest position
examined, including a position that did not match the filter. A read that
is refused or that times out is tried again, including the first read. A
temporary failure to look up the host name is tried again the same way. The
store logs one warning, waits, and tries again, with a longer wait each time.
When the read works again it logs that the connection is back. Once those
tries run out, the subscription ends with an error. A wrong host, a name
that does not resolve, or a TLS error ends the subscription with
`EventSubscriptionFailedException`. Cancel and dispose end it without an error.

An append sends a Postgres NOTIFY wake-up in the same transaction when
`NotifyOnAppend` is true (the default). NOTIFY is Postgres's wake-up message.
The channel name starts with `ld_`. A long schema is shortened and a short
hash is added so the name fits in 63 bytes and two schemas stay apart.
NOTIFY and LISTEN use that same name. The message is the newest position.
It carries no event. The events table is the record. A lost wake-up delays
the next read.

One listener per store reads that channel. It uses `ListenConnectionString`
when that is set, and `ConnectionString` otherwise. The listener does not
keep a transaction open. It reads a burst, then waits. If the connection
drops, it waits with a growing pause, connects again, and subscribers read
from their checkpoints.

`BackupPollInterval` (default 1 second) is how long a subscription waits
between reads while the listener is connected and the visible head has
caught up. A wake-up ends the wait early. `PollOnlyInterval` (default 100
milliseconds) is the wait when the listener is not used. A save in this
process also ends the wait early, on either interval. The wait is chosen
again each time. An outage uses the poll-only interval.

A wake-up names a committed position. When an open transaction still hides
that position, the read misses the row and that wake-up is spent. The
subscription reads again on a short retry until the position is visible.

At startup the listener opens its connection and sends a probe wake-up.
If that connection cannot be opened, the listener keeps trying for as long
as a subscription is still reading. When the subscription ends, the listener
stops. If the connection opens but the probe does not come back, or the
host name contains `pooler` or `pgbouncer`, or the port is 6543, the store
logs one warning and stops trying to listen. Set
`ListenConnectionString` to a direct Postgres connection, or to a session
pooler, when the app connection goes through a transaction pooler. PgBouncer
in transaction mode cannot keep a listen session. On that app connection,
set Npgsql's `No Reset On Close=true`.

Set `NotifyOnAppend` to false to skip the wake-up. Subscriptions then use
`PollOnlyInterval`. A save in this process still wakes them.

`PostgresNotificationQueueHealthCheck` reads `pg_notification_queue_usage()`,
the fraction of the notification queue in use. The result is healthy below
0.5, degraded from 0.5, and unhealthy from 0.8. Pass other marks to the
constructor.

```csharp
services.AddHealthChecks()
    .AddCheck(
        "lawndart-postgres-notifications",
        new PostgresNotificationQueueHealthCheck(connectionString));
```

An append that sends a wake-up fails when that queue is full. A listener
that has stopped reading is the usual cause.

## Snapshots

`UsePostgres(...).WithSnapshots(...)` registers the snapshot stores. Call
`InitializeSchemaAsync` so `event_snapshots` and `dcb_snapshots` exist.
One row per stream, and one row per dynamic consistency boundary hash. A
write replaces that row. State is `bytea`. The checksum is a SHA-256 of
those bytes. A missing snapshot, a bad checksum, or a snapshot that cannot
be read returns empty and the repository replays the events.

A stream snapshot row is keyed by `stream_key`. Saving a snapshot for a
stream that has no streams row yet adds that row with version -1 and no
events, the same as SQL Server, so a later append that expects a new stream
still succeeds. A save for an existing stream only reads the tenant and
stream keys.

A dynamic consistency boundary snapshot is stored under the same 64-character
hash as on SQL Server. The plaintext load tags are stored beside the hash.
After a restore, the repository replays events that landed after the
snapshot.

## Outbox

`EnableOutbox` writes an outbox row for each event this context declares with
`PublishEvents`, in the same append statement as the events. An undeclared
event is stored and gets no row. There is no publish-everything option. A
rolled-back append leaves no outbox row. The row id is the source event id
and is not unique. The primary key is `global_position`.
The payload is the integration event. Metadata is the reduced notice, stored
as jsonb. See [Outbox pattern](../OUTBOX_PATTERN.md).

`GetUnprocessedAsync` claims rows in position order. It sets `claimed_until`
to the current time plus `OutboxClaimLease` (default 30 seconds) and skips a
row another claim already holds. A claim that has expired can be claimed
again. `TimeSpan.Zero` lets the next poll claim the row again. Marking a row
processed, or recording a failure, clears the claim. A dead-lettered row stays
out of the claim until it is reset. Reset clears the dead-letter time and sets
attempts to 0. The sweep deletes sent rows after `OutboxSentRetention`
(default 7 days). `TimeSpan.Zero` deletes the row when it is marked sent.
Dead-lettered rows stay.

The table is `outbox` in the context schema. It is not partitioned. The
primary key is `global_position`. `ix_outbox_pending` covers rows that are
not processed and not dead-lettered. `ix_outbox_sent` covers processed rows.
The table is created with `fillfactor = 70`. Autovacuum uses a vacuum scale
factor of 0.01, a vacuum threshold of 1000, an analyze scale factor of 0.02,
and an analyze threshold of 1000. Those settings are applied again on every
initialize. The app role grant already includes `DELETE`.

`InitializeSchemaAsync` adds the table when it is missing. The outbox format
stamp is 7, a `schema_info` row with component `outbox`. Any other stamp is
refused. Recreate the outbox table. See
[Changing the layout of an existing outbox](../OUTBOX_PATTERN.md#changing-the-layout-of-an-existing-outbox).
A process still running 0.7.0-alpha.1 calls the original
append function and can keep appending. That process does not write outbox
rows, and the store does not report that.

Deploy this version with `EnableOutbox` false until no 0.7.0-alpha.1 copy can
run. An older copy that restarts can run its own schema setup at startup.
Run schema setup from your deploy step instead, and make sure no older copy
can start before turning on `EnableOutbox`. See
[Schema initialization](../SCHEMA_INITIALIZATION.md).
On a brand-new database during a mixed-version deploy, initialize the event
store with the new version first, because the 0.7.0-alpha.1 event store cannot
initialize a schema that the new inbox created first.

```csharp
services.AddBoundedContext("default")
    .WithEventTypes<CounterCreated>()
    .PublishEvents(events => events.Publish<CounterCreated>())
    .UsePostgres(o =>
    {
        o.ConnectionString = connectionString;
        o.EnableOutbox = true;
    });
```

`Publish<CounterCreated>()` sends that event as stored. Use `Publish<T>()`
when the event already lives in a contracts project. `Translate` is the
normal case. The store fails to open when `EnableOutbox` is true and nothing
is declared. The message lists the context's event types.

Register an `IOutboxPublisher` before the host starts. `UsePostgres` starts
the outbox processor for that context when `EnableOutbox` is true.

The inbox is `LawnDart.Messaging.Postgres`. See
[Messaging.Postgres](messaging-postgres.md). Projection views are in
`LawnDart.Projections.Lightweight.Postgres`. Schema setup is in
[Schema initialization](../SCHEMA_INITIALIZATION.md). Hosting, including
PgBouncer, is in [Postgres hosting](../POSTGRES_HOSTING.md). Partitions and
tenants are in [Position ranges](../POSITION_RANGES.md).
Backend differences are in [Backend differences](../BACKEND_DIFFERENCES.md).
