# LawnDart.EventSourcing.SqlServer

Durable SQL Server implementation of `IEventLog` plus the typed `IEventStore`
session. Same repositories and domain types as InMemory; only the backend
changes. The log stores records (event name, schema version,
payload-format number, payload bytes, metadata JSON). The session
serializes on append and reads them back into objects.

Take it when InMemory is no longer enough. Keep the same bounded-context
name so projections and HTTP mapping stay pointed at the same stack.

SQL Server 2019 or later. CI runs the SQL Server tests on SQL Server 2019 (the oldest supported release) and on the current release. Set `LAWNDART_MSSQL_IMAGE` to point the tests at another image.

## Names and schema

Tables, columns, indexes and sequences have lower-case snake_case names:
`events`, `event_tags`, `event_types`, `tags`, `streams`, `stream_tags`,
`tenants`, `schema_info`, `append_fence`, and the sequences `event_position`
and `stream_key_sequence`. A table or column name never needs quoting.
Columns, keys, and indexes are in [SQL Server tables](../SQL_SERVER_TABLES.md).

The default context keeps its store in the `lawndart` schema. Any other
context uses its own name as the schema, so two contexts in one database do
not share tables. Set `SchemaName` to choose another schema. Both stores check
at registration that no two contexts in the app resolve to the same schema.
`UseSqlServer` and `UsePostgres` throw when they do. Earlier releases used
`dbo` by default. When `SchemaName` is not set, the new schema has no store, and `dbo` holds one, the store
throws and tells you to set `SchemaName` to `"dbo"` or to recreate the
database. It does not create an empty store next to the old one.

## Payload layout

One payload column: `payload VARBINARY(MAX) NOT NULL`. `schema_version`
(`INT`), `codec_id` (`TINYINT`), and `event_type_id` (`INT`) are `NOT NULL`
with no defaults. The session stamps all three on append. Event names
live in an `event_types` lookup (`id INT IDENTITY`, `token NVARCHAR(500)`
unique). `events` stores `event_type_id`; the store
caches each event name and its id both ways at schema init so reads do
not join. A cache miss reloads `event_types` once. If the id is still
missing, the read throws and names drop-and-recreate. It does not invent
an event name.

Type filters are `event_type_id IN (...)`. A queried event name that is not in
the cache matches zero rows. A query whose names are all absent does not
emit SQL. `IEventLog.AppendAsync`
still accepts an event name that is not in the lookup yet: get-or-insert runs in its
own short transaction and commits before the append transaction opens.
An orphan `event_types` row is harmless.

`tags` on an event is `NVARCHAR(MAX)` and is a read projection only. DCB queries
and append-condition checks use the `event_tags` side table. `tags` stores
each tag text once per tenant (`tag_id BIGINT IDENTITY`, `tenant_key INT`,
`tag NVARCHAR(256)` with collation `Latin1_General_100_BIN2`). The same text
in two tenants has two ids. Tag equality is ordinal. `student:{id}` and
`Student:{id}` are different tags. `event_tags` and `stream_tags` store that
`tag_id`. `event_tags` also stores `global_position` and `event_type_id`,
clustered on (`tag_id`, `global_position`). `ix_event_tags_type` on
(`tag_id`, `event_type_id`, `global_position`) serves a tag and event type
read. A query for a tag, a tag and an event type, several tags, or any of
several items reads `event_tags`. The events table is joined to return the
matching events. A tenant read seeks that tenant's id. An across-tenant read
seeks every id of the text on (`tag_id`, `global_position`). Those tables are
always created and always written. See [Tagging](../TAGGING.md). There is no `UseEventTagsTable` flag
and no `OPENJSON` fallback on the `tags` column.
Metadata is UTF-8 JSON in a `VARBINARY(MAX)` column, and snapshot state is
`VARBINARY(MAX)` too. Postgres keeps `jsonb` for both.

A subscription read asks for one page (`SubscriptionBatchSize`) up to
the gap-free head. The scan cursor then moves to the highest position
examined, including positions that did not match the filter. A failed
read completes the subscription with `EventSubscriptionFailedException`.
Cancel and dispose still end it without an error.

After a save in this process commits, the store signals the newest global
position (`ISignalsNewEvents`). The subscription takes a ticket before it
reads. It then waits on that ticket or `SubscriptionPollInterval`,
whichever comes first, and reads again from its checkpoint. A save that
commits after the ticket wakes it at once. The signal carries no events.
When that position is still ahead of the gap-free head, the subscription
reads again on a short retry. The open transaction that hides the row does
not signal when it ends. A save from another process is still picked up on
the poll interval once the head has caught up. A listener outside the store
can raise the same signal.

A type filter reloads `event_types` when a name is missing from the
process cache. The current end is taken before that reload. A name that is
still absent matches no rows, and this read stops at that end. Events for
the other names are still returned. `TypesResolved` is false when any
requested name is still absent. Events up to the last one returned are
delivered. The position does not move past them to the current end until
every requested name is stored. A projection reads the range again on the
next poll.

Each appended record has an `event_id` (`UNIQUEIDENTIFIER`). It is stored, not
unique. The same id on a second stream, a second tenant, or a second append is a
second row. A typed append stores `IEvent.Id`, including when several appends share one
`EventMetadata` object. A raw append uses metadata `EventId` when that
value is a GUID. Otherwise the store mints one before the commit and
reuses it if the commit is retried inside the same call. The outbox row
copies that same id. The outbox primary key is the position, so a repeated
id is two outbox rows. Earlier releases threw
`EventAlreadyAppendedException`. That type is removed.

The store does not send an append again after `Commit` has been attempted.
See [Appends with an unknown outcome](#appends-with-an-unknown-outcome).

Every append takes named SQL Server locks (`sp_getapplock`, owned by the
transaction) before it reads or writes anything, and holds them until it
commits or rolls back. They live only in SQL Server's lock memory and read
no table pages:

- One store lock per events table. Every append takes it shared.
- One lock per tag. An append takes a shared lock on each tag it writes.
- An append with an `AppendCondition` takes an exclusive lock on each tag in
  the condition. When the condition has no items, or any item has no tags
  (event types only, or `Query.All()`), it takes the store lock exclusive.
  That append waits for every append in progress, and new appends wait for
  it, the same as on Postgres. The DCB repository never builds that shape.
- An append with more distinct tags than `AppendLockTagThreshold` (default
  64) takes the store lock exclusive and no tag locks.

The locks, the condition or version check, and the inserts go to SQL Server
as one batch. The batch reserves every event position with one call to
`sp_sequence_get_range`. Commit is the next call. The expected version check
and the insert both use the stream version read while that stream row is locked.

The store lock comes first, then the tag locks sorted by name, so appends
always ask in the same order. Lock names are a short prefix and a hash of
the schema, the events table and the tag, so any tag length fits. Two names
with the same hash only make two appends wait for each other. A lock that is
not granted is retried like a deadlock (`MaxRetryCount`). The condition
check runs after the locks as a plain read. Any event that matches it was
committed before the locks were granted, or its append is still waiting for
them. After the locks, the check also looks up its event type names again,
so an event whose type was stored for the first time just before is seen.

## Events table

`events` is clustered on `global_position`. A catch-up
read walks that order.

Each row stores `stream_key` (`BIGINT`) instead of the stream id text. A
dynamic consistency boundary event has `stream_key` 0 and no row in `streams`.
`streams` maps (`tenant_key`, `stream_id`) to `stream_key`. It is clustered on `stream_key`.
`stream_id` has a binary collation, so stream ids are case sensitive.
`acme:Order:1` and `acme:order:1` are different streams, as on Postgres.
A stream load is one statement. It finds the stream row, then reads the index
`ix_events_stream` on (`stream_key`, `version`). That index is not unique and covers the
event type, schema version, codec, and `recorded_at` (the commit time the store writes when the event is committed). `EventMetadata.Timestamp` is a different value. The store leaves it as written.

Tenants are rows in `tenants`. `tenant_key` is an `INT`. Key 0 is the reserved
`default` tenant. `tenant_id` has a binary collation, so tenant ids are case sensitive.
A write adds the tenant row when it is missing. `events.tenant_key` holds the key.
With `Tenancy.Shared` an index on (`tenant_key`, `global_position`) serves tenant scans.
`ix_events_type` on (`event_type_id`, `global_position`) serves type filters.

## Position ranges

`events` and `event_tags` are split into ranges of global position when
`PositionPartitioning` is null or true. `PartitionSize` is the number of
positions in one range. The default is 100,000,000, and it must be from
10,000 to 10^15. `Tenancy.Isolated` is refused at startup in this release,
so a null setting means ranges are on. Both values are stamped in
`schema_info` (`partitioning`, `partition_size`, `partition_count` 0).
A later open with the other choice, or with a different size, is rejected.
To change the layout and keep the events, see
[Changing the layout of an existing store](#changing-the-layout-of-an-existing-store).

The split is one `RANGE RIGHT` partition function and one scheme, shared by
both tables. Every range is on `PRIMARY`. The function and scheme names
include the schema and the events table, because those objects belong to the
database: `pf_lawndart_events_position` and `ps_lawndart_events_position`
for the defaults. Range `n` holds positions `n * PartitionSize + 1` through
`(n + 1) * PartitionSize`. A position past the last boundary is stored in
the last range. An append does not fail because a range is missing.

The store keeps two empty ranges above the newest position.
`InitializeSchemaAsync` creates them on the setup connection
(`MigrationConnectionString`, or `ConnectionString` when that is null).
Appends add the next empty ranges in the background. The background check
stops at the first boundary that already has rows, and it does not split
later empty boundaries past that one. `InitializeSchemaAsync` does not
report a hole and does not repair one. `EnsurePartitionsAsync` is the repair.
It creates every missing boundary from the first range through the two empty
ranges ahead, including a gap in the middle and a range that already holds
rows. That takes a schema lock and moves those rows, so run it when the
database is quiet. The work runs in `ensure_event_partitions`, which runs as
its owner. The app login needs `EXECUTE` on that procedure. Setup grants
`EXECUTE` to `PUBLIC`. `VerifySchemaAsync` checks the function and the scheme.
When a background split fails, the store
logs one warning and waits 30 seconds. It also logs one warning when the
newest position enters the last range.

`RowCompressionOnEvents`, `RowCompressionOnEventTags`, and
`RowCompressionOnStreamTags` default to true. Set one to false to create
that table without row compression. `stream_tags` is not split into ranges.
A later open with a different compression choice is rejected.

`VerifySchemaAsync` checks the stamp, the function, the scheme, that the
indexes are aligned, the procedure marker
`LawnDart:ensure_event_partitions:1`, and row compression. It also checks
ranges from the first through the one that holds the newest position.
When many ranges are missing it names the first ones and how many more.
It does not pass while a range is missing, or while those newest rows still
sit in the last range. A missing function or scheme is reported as itself.
These ranges are
only a storage layout. They are not the projection work split by partition
hash. See [Position ranges](../POSITION_RANGES.md).

The stream registry is always on. `EnableStreamRegistry` and `AutoMaintainRegistry` are
removed. An append locks that
stream's registry row until it commits, so a second append of the same
stream waits. An append of a different stream does not wait on that row.
When both name the same expected version, the one that waits throws
`ConcurrencyException` after the first commits. The stream keeps that first
append. The append also writes the stream's tag rows in `stream_tags`. No trigger does it.

`event_snapshots` uses that same `stream_key`. One row per stream.

`events_readable` shows the stream id text and the tag text. It joins
`streams` for the id and `event_types` for the event name. The tag text is
the `tags` column on the event.

Init writes one row to `schema_info` (`component` = the events table name, `format` 7)
in the same transaction that creates the tables, and writes it last. When
`SchemaName` is not set and `dbo` holds a store, the call throws
`InvalidOperationException` before the format check. See
[Upgrading](#upgrading-from-an-earlier-release). With `SchemaName` set to
`"dbo"`, a stamp other than 7 is refused. That includes format 6 and the
extended property `LawnDart_SchemaFormat`. Store tables with no stamp are
refused. A format 7 stamp on tables that do not match this layout is refused.
The call throws `IncompatibleEventStoreSchemaException` and names drop and
recreate. That check rolls back. The store tables are not changed. Back up
first.
See [Upgrading](#upgrading-from-an-earlier-release).

`row_version` and `append_fence` are part of a format 7 table.

`row_version` is the commit horizon. An append inserts an `append_fence` row
before it reserves a sequence, so the transaction owns a rowversion first.
The same batch deletes that fence row. The transaction still holds the
rowversion until it commits.
Global reads and `GetCurrentSequenceAsync` include a row only when its
rowversion is below `MIN_ACTIVE_ROWVERSION()`. A sequence reserved by an
open append stays invisible while that append is open. A later committed
sequence stays invisible with it.

`ReadHorizonGracePeriod` (default 30 seconds) is how long one unfinished
write may hold that horizon. Thirty seconds covers a lock wait or a slow
batch. A stuck write then stops holding every reader. When the same write
is still open after the grace period, readers move to the highest committed
sequence and log a warning. The warning names the blocking session when
SQL Server reports it, and how long the write has been open. That name
comes from `sys.dm_tran_active_transactions`,
`sys.dm_tran_session_transactions`, and
`sys.dm_tran_database_transactions`. SQL Server and Azure SQL Managed
Instance need `VIEW SERVER STATE`. On Azure SQL Database, grant
`VIEW DATABASE STATE` on the database. Basic, S0, S1, and databases in
an elastic pool do not accept that grant for these views. Use the server
admin, the Microsoft Entra admin, or the `##MS_ServerStateReader##`
server role there. Without the permission the warning reports session
`unknown` and transaction `unknown`. The grace period still moves
readers to the committed rows. The hold time then starts when this
process first sees that stable head. Set the option to
`Timeout.InfiniteTimeSpan` to wait until the write ends. `TimeSpan.Zero`
moves readers forward once the write has been open for more than zero
milliseconds.

A row that commits below a head taken after that move is a skipped event.
The process that moved the horizon logs an error when a later check sees
the row. The watch list lives in that process. After a restart, or when
the process exits before the late commit, the late row is quiet. A read
whose window still starts at or below the sequence can still return the
row, and that read does not log. The in-memory store has no rowversion
horizon. A rolled-back sequence is a permanent gap. Readers continue at
the next committed row.

A transaction that writes any `rowversion` in this database holds the
horizon for every reader. Read-only work does not.

`{table}_readable` projects `CAST(payload AS VARCHAR(MAX)) AS event_json`
alongside the scalar columns and the event name from `event_types`.
The columns are `event_json`, `event_type`, `event_type_id`,
`schema_version`, and `codec_id`. Non-ASCII text needs a `_UTF8` collation
on that cast (an operator choice). The store does not detect server capability.

```sql
SELECT event_json, event_type, event_type_id, schema_version, codec_id
FROM lawndart.events_readable;
```

With `EnableOutbox` true, an append writes an outbox row for each event the
context declares with `PublishEvents`. The row is the integration event:
payload bytes (`VARBINARY`), payload-format number `CodecId` (`TINYINT`), and
`SchemaVersion` (`INT`), none of them with a column default. An undeclared
event is stored and gets no row. There is no publish-everything option.
The table is `outbox`. Columns use the same names as Postgres, including
`global_position` and `event_id`. The primary key is clustered on
`global_position`. `ix_outbox_pending` and `ix_outbox_sent` are filtered
indexes. The stamp is a `schema_info` row, component `outbox`, format 7.
An older outbox table is refused. Recreate it. See
[Changing the layout of an existing outbox](../OUTBOX_PATTERN.md#changing-the-layout-of-an-existing-outbox).
`EnableOutbox = true` writes those rows whether or not an `IOutboxWriter` was
injected. `OutboxClaimLease`
(default 30 seconds) is how long a claim hides a row. The sweep deletes a
sent row after `OutboxSentRetention` (default 7 days). `TimeSpan.Zero`
deletes the row when it is marked sent. The app login needs `SELECT`,
`INSERT`, `UPDATE`, and `DELETE` on the outbox. A row that exhausts
publish attempts is dead-lettered. `ResetDeadLetteredAsync` and
`ResetAllDeadLetteredAsync` clear that state on this context's table so
the processor publishes the row again. See
[Outbox pattern](../OUTBOX_PATTERN.md#dead-letters).

## Appends with an unknown outcome

The store sends an append once. After the commit is attempted, it reads the reserved positions with `READCOMMITTEDLOCK` and does not send the append again. A commit that is still arriving is visible when that read finishes. Under read committed snapshot, a plain read of an open append sees no row. The locking read waits until that transaction ends.

When every reserved position holds this append's event id and tenant, the call returns that append. One copy is stored, including one outbox row when the append writes an outbox row.

When the read completes and a position is missing, the original exception reaches the caller. The caller may send the append again. That includes a commit that throws before it finishes, and a session killed at commit: nothing is stored, and the same append sent again is stored once.

When the read itself fails, or the positions cannot be compared to the event ids, the call throws `AppendOutcomeUnknownException` in `LawnDart.EventStore`. Before sending the append again, read the stream. For a conditional dynamic consistency boundary append, run the condition's query. A direct read of that stream throws `ArgumentException`.

A cancellation during the commit is read the same way. The call returns the landed append, throws the original error, or throws `AppendOutcomeUnknownException`. The original error can be `OperationCanceledException` when the read completes and nothing was saved. A cancellation before the commit is attempted still throws `OperationCanceledException`. The read ignores the caller's token, so a cancelled call waits until that read finishes. The wait stops at the connection timeout, at `LOCK_TIMEOUT` 30000, or at `CommandTimeout` 60.

A later send after `AppendOutcomeUnknownException`:

- An expected version throws `ConcurrencyException` and leaves one copy.
- A dynamic consistency boundary condition that matches its own tags throws `ConcurrencyException` and leaves one copy.
- No expected version and no condition stores the append again, including the same event id. Event ids are stored, not unique. See [Backend differences](../BACKEND_DIFFERENCES.md).

A transient error before the commit is attempted is retried within `MaxRetryCount`. One copy is stored. A transient error after the commit was attempted is not retried.

Killing idle pooled connections leaves the first append stored once. The next append throws `SqlException` or stores one row.

## Registration

```csharp
ctx.UseSqlServer(o =>
{
    o.ConnectionString = connectionString;
    o.Tenancy = Tenancy.Single;
});
```

Registers the same store as keyed `IEventStore`, `IEventLog`, `IStreamRegistry`,
and `IEventStoreSubscriptions`.

Optional `WithSnapshots` and outbox (`EnableOutbox` on `EventSourcingOptions`,
which this options type inherits). Call `PublishEvents` after `WithEventTypes`
when the outbox is on. `Publish<T>()` sends an event that already lives in a
contracts project. `Translate` is the normal case. Snapshot write
durability is the same channel + hosted consumer as InMemory; see
[SNAPSHOTS.md](../SNAPSHOTS.md). Integration tests use Testcontainers and
are tagged `Category=Integration`. The shared contract
(`Category=Contract`) runs the same store checks on SQL Server. Schema
format, column layout, collation, identifier quoting, stream id length, and
multi-context schema setup stay in the SQL Server test project. See
[BACKEND_SELECTION.md](../BACKEND_SELECTION.md).

InMemory remains the documented default for local work and Academy.

## Stream pages

`ListStreamsAsync` reads active streams in stream id order. The order is the binary order of `streams.stream_id`, which the unique index on (`tenant_key`, `stream_id`) and `ix_streams_stream_id` serve. A prefix matches those exact characters, the same way the in-memory store and Postgres do. A full-width digit (U+FF11) or a superscript (U+00B2) is not a plain digit. Prefix matching is case sensitive. A page limited to an aggregate type reads `ix_streams_aggregate_type` on (`aggregate_type`, `stream_id`).

Tags for that list live in `stream_tags` (`tag_id`, `stream_key`). The primary key is (`tag_id`, `stream_key`), and `ix_stream_tags_stream` serves the other direction. The tag text lives in `tags`, once per tenant. A tag page joins `tags` on the text, then `stream_tags`, then active streams, and continues from the last stream id. `GetStreamsByTagAsync` requires `tags.tenant_key` to equal `streams.tenant_key`. An append writes the stream's tag rows in its own transaction. There is no trigger and no backfill.

## Changing the layout of an existing store

`PositionPartitioning`, `PartitionSize`, and the three row compression
options are fixed when the store is first set up. Changing them on the app
does not change the database. Initialize and verify refuse the old layout
and name `docs/POSITION_RANGES.md`.

Path A copies the rows into a new schema or a new database and keeps
`global_position` and the ids. Use a new schema name. Do not rename the old
schema. Path B rebuilds the SQL Server tables in place: every index of
`events` and `event_tags` moves onto the partition scheme or onto
`PRIMARY`, compression is rebuilt on `events`, `event_tags`, and
`stream_tags`, and the `schema_info` stamp is updated by hand.
`InitializeSchemaAsync` then replaces `ensure_event_partitions`. It does
not switch the layout for you. The rebuild rewrites the data with the app
stopped.

Stop writers and drain the outbox first. Checkpoints keep working when
positions are kept. `RebuildAsync` is the fallback when they are not.
Snapshots can be left empty.

The statements, and the Postgres path, are in
[Changing the layout of an existing store](../POSITION_RANGES.md#changing-the-layout-of-an-existing-store).

## Upgrading from an earlier release

A store from 0.7.0-alpha.8 normally sits in `dbo`. Events are format 6, the
outbox is format 2, and the inbox is format 2.

With `SchemaName` unset, `InitializeSchemaAsync` uses schema `lawndart`. It
creates that schema when it is missing. That statement is not in the later
transaction, so an empty `lawndart` schema can remain. The call then throws
`InvalidOperationException` and tells you to set `SchemaName` to `"dbo"` or
to recreate. That check runs before the format check. The store tables are
not changed.

With `SchemaName` set to `"dbo"`, a format 6 store throws
`IncompatibleEventStoreSchemaException`. The format check runs in a
transaction, and that transaction rolls back. The store tables are not
changed. The same exception is thrown when store tables exist and have no
stamp, and when a format 7 stamp sits on tables that do not match this
layout. Back up the database, drop the store tables, and run
`InitializeSchemaAsync` again. No rows are copied.

A format 7 store from this release whose position ranges, range size, or row
compression do not match the options throws `InvalidOperationException`.
Those rows can stay. See
[Changing the layout of an existing store](#changing-the-layout-of-an-existing-store).
A new database created with `PositionPartitioning` set to false stays
supported. The tables are not split. Row compression is on unless you turn
it off per table. Format stays 7.

The default schema moved from `dbo` to `lawndart`. To keep reading a store in `dbo`
that was created by an earlier release, set `SchemaName = "dbo"`. Without it the store
throws on startup and says so. The format number is stored in `schema_info`. Earlier
releases kept it in an extended property on the events table.

Stream ids and tenant ids are now case sensitive on SQL Server, as they already are
on Postgres and in memory. A stream that was addressed with two different spellings of
the same id is two streams now.

Event ids are not unique. Code that caught `EventAlreadyAppendedException` no longer
gets it. The same id appended twice is stored twice. The outbox primary key is the position.

Call `InitializeSchemaAsync` on the SQL event store once on each database
before the new process reads. Run that call from a deploy or admin step.
Normal app startup does not run it. At startup, call `VerifySchemaAsync` on
the event store, the outbox writer, and the snapshot store. It reads the
stamp and the objects. It does not create or change them. See
[Schema initialization](../SCHEMA_INITIALIZATION.md).
The event store initialize creates the outbox. Call `InitializeSchemaAsync`
on the outbox writer when you set the outbox up on its own, including before
the event store. Both use the setup connection. Call `InitializeSqlInboxStoreAsync` when the inbox
is SQL Server. A second call on a table that is already current returns.

Outbox format is 7. The stamp is a `schema_info` row, component `outbox`.
An older stamp, including the extended property from an earlier release, is
refused. Recreate the outbox table. `published_to` records which outbox
publishers already published a row. Inbox format is 7. The stamp is a
`schema_info` row, component `inbox`. The clustered primary key is `id`.
`message_id` has a unique nonclustered index. Columns are `id`, `message_id`,
`processed_at`, and `claimed_at`. An earlier stamp, including
`LawnDart_InboxSchemaFormat`, throws `IncompatibleInboxSchemaException`.
Recreate the inbox table. The inbox schema defaults the same way as the event
store: `lawndart` for the default context, the context name otherwise. The
table name defaults to `inbox`.

## Related

- [Package map](README.md)
- [SQL Server tables](../SQL_SERVER_TABLES.md)
- [Schema initialization](../SCHEMA_INITIALIZATION.md)
- [Backend selection](../BACKEND_SELECTION.md)
- [Outbox](../OUTBOX_PATTERN.md)
- [Production shape](../learning-path/08-production.md)
