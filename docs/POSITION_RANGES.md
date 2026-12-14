# Position ranges

The events table and the event tags table are split into ranges of global
position. Postgres and SQL Server use the same options, the same `schema_info`
stamp, and the same range numbering. The layout is chosen when the schema is
created. Streams, stream tags, snapshots, the outbox, the inbox, projection
views, checkpoints, and the runner lease table, the tenants table, and the
tags table are plain tables. Event, stream, and snapshot rows store a
whole-number `tenant_key`. The `tenants` table holds the tenant text. Key 0
is the reserved `default` tenant. The `tags` table holds each tag text once
per tenant with a whole-number `tag_id`, and event and stream tag rows store
that id.

Postgres tables run on Postgres 15 or newer. The `C` collation compares raw
bytes, so stream ids and tags match exactly, including case. SQL Server uses
the `Latin1_General_100_BIN2` collation for the same match. See
[Backend differences](BACKEND_DIFFERENCES.md).

## Tenant key

One rule on every write and every read:

- A stream id with three or more colon-separated parts stores the first
  part as the tenant key, when that part is not empty.
- Any other stream id stores the tenant key `default`.
- An empty tenant id is rejected. The `tenants` table check rejects an empty
  `tenant_id` as well.
- `default` in any casing is a reserved tenant id when `ValidateNames` is
  true (the default). Set `ValidateNames` to false to keep an existing
  tenant id of `default`.
- `Tenancy.Shared` (the default) rejects a missing tenant before the
  key is chosen.
- With `Tenancy.Single` and `SingleTenantId` null, a stream without a tenant
  prefix stores `default`. Stream metadata still reads the tenant from the
  stream id, so that stream does not report `default`. With `SingleTenantId`
  set, streams use `{SingleTenantId}:{type}:{id}` and store that tenant id.

`acme:Order:1` stores tenant `acme`. `Order:1` stores tenant `default`.
`:order:1` has an empty first part, so it stores `default` rather than an
empty string.

A stream id prefix with three or more colon-separated parts, and a
non-empty first part, limits a list to that tenant. A shorter prefix can
match more than one tenant.

## Position ranges

`events` and `event_tags` are partitioned by range on `global_position`.
Range `n` holds positions `n * PartitionSize + 1` to `(n + 1) * PartitionSize`.
On Postgres each range is its own table, named `events_p{n}` and `event_tags_p{n}`.
On SQL Server both tables stay one table each, and a partition function splits them.

These ranges are only a storage layout. They are not the projection work split
by partition hash (`PartitionFilter`, `QueryItem.ForPartition`,
`ConsistentHashPartitioningService`), which works the same with ranges on or off.

- `PartitionSize` defaults to 100,000,000 positions. It must be from 10,000
  to 10^15.
- `PositionPartitioning` turns ranges on or off. When it is null (the
  default), ranges are on for `Tenancy.Single` and `Tenancy.Shared`.
  `Tenancy.Isolated` is refused at startup in this release. With ranges off,
  both tables are plain tables.
- The choice and the size are stamped in `schema_info` (`partitioning` and
  `partition_size`) on the first `InitializeSchemaAsync`. A later open with
  ranges turned the other way, or with a different size, is rejected. To
  change the layout and keep the events, see
  [Changing the layout of an existing store](#changing-the-layout-of-an-existing-store).

### Ranges made ahead of time

The store keeps two empty ranges above the range that holds the newest
position:

- `InitializeSchemaAsync` creates them, on the setup connection.
- After an append, when the newest position gets within two ranges of the
  last range the store knows of, the store adds the next ranges in the
  background. The append does not wait for this. When that background work
  fails, the store logs one warning and waits 30 seconds before it tries
  again. It also waits 30 seconds when it makes no progress, because the
  newest position the store saw is above what the sequence handed out, for
  example after a restore.
- `EnsurePartitionsAsync` adds those ranges on demand, for an admin tool or
  after a bulk load that moved the position sequence. On SQL Server it can
  also split a range that already holds rows. See SQL Server below.

How a store handles a range that is not there yet is below, under Postgres
and under SQL Server.

## Postgres

With ranges on, the events and event tags table names must be 40 bytes or
shorter, so the range names fit in a Postgres name.

An append that reaches past the last range the store knows of checks for
itself, inside its own transaction, and adds the missing range first. When
another append attached that range a moment earlier, the insert can still
use the list of ranges its transaction read before; the store then tries
the append again in a new transaction, as it does after a deadlock. With
the grants below, an append does not fail because a range is missing.
Without `EXECUTE` on `ensure_event_partitions`, an append past the ranges
made so far fails.

`EnsurePartitionsAsync` makes ranges only up to the sequence.

All of this goes through one function, `ensure_event_partitions`. It runs as
the schema owner, with a fixed search path, so the app role does not need
rights to create tables. It takes an advisory lock while it adds ranges, so
many nodes can call it at once and each range is created once. It also works
inside a repeatable read or serializable transaction: a range another caller
made in the meantime counts as made. It creates each new range as a separate
table and then attaches it, which does not block appends or reads on the
other ranges. It never recreates a range below the newest one, so a range
that was detached to archive old events stays gone. It only makes ranges up
to a few above the newest position handed out.

### Grants for the app role

When `InitializeSchemaAsync` runs with `MigrationConnectionString`, it grants
the app role what it needs. A role set up by hand needs:

```sql
GRANT USAGE ON SCHEMA lawndart TO app;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA lawndart TO app;
GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA lawndart TO app;
GRANT EXECUTE ON FUNCTION lawndart.append_to_stream TO app;
```

- `ensure_event_partitions` is granted to `PUBLIC` when it is created. Calling
  it still needs `USAGE` on the schema, which the app role has. If your
  database removes `PUBLIC` rights on functions, also grant `EXECUTE` on
  `ensure_event_partitions` to the app role.
- Range tables made later need no grants. Reads and writes go through the
  parent tables.

### Keys and indexes

- The primary key on `events` is `global_position`. One sequence,
  `event_position`, numbers every event in the schema. A losing version
  check does not take a number.
- Stream reads use a non-unique index on `(stream_key, version)`.
  Each range has its own copy of that index. A stream read cannot narrow by
  position, so it looks in every range, including the empty ones ahead. The
  cost of a stream read grows with the number of ranges. The `streams` row
  holds the stream version and is what rejects a second write of the same
  version. Events do not store stream id text; a read joins `streams` when
  it needs the public stream id, except for the reserved dynamic consistency
  boundary stream, which uses stream key 0 and has no streams row.
- Event type reads use `(event_type_id, global_position)`.
- With `Tenancy.Shared`, reads for one tenant use `(tenant_key, global_position)`.
- A small block range index on `recorded_at` serves commit-time limits (`toCommitTimestamp`). The store writes `recorded_at` when the event is committed. Postgres cuts that instant to whole microseconds and reuses it for every retry of the same append. `EventMetadata.Timestamp` is a different value. The stores leave it as written.
- The primary key on `event_tags` is `(tag_id, global_position)` and also
  carries the event type, so a tag and type read does not need to visit
  `events`. The tag id already names the tenant, so `event_tags` has no
  tenant column.
- `ix_event_tags_type` on `(tag_id, event_type_id, global_position)` serves a
  tag and type read, so a rare event type does not walk every row of a common
  tag.
- A read with a few tags in one item joins one `event_tags` lookup per tag
  on the global position. An item with many tags reads all of their rows in
  one pass and keeps the positions that have every tag.
- A tag id belongs to one tenant. A read across tenants matches each tag on
  any tenant's id for that text, in one statement. An event's tag rows hold
  the ids of its own tenant, so an event matches only when it carries every
  tag of the item. The store keeps every tenant's ids for a tag text in memory
  for these reads. The same statement counts the `tags` rows for its texts,
  and when a tenant has added one since, the store looks the texts up again
  and reads again.
- Tag tables are created with `parallel_workers = 0`. A tag read returns one
  page of results, and a parallel plan costs more to start than the read
  itself.

### Event ids and retried appends

Event ids are not unique on Postgres, and there is no index on them. Two
appends that use the same event id are both saved.

The expected version on a stream append and the condition on a dynamic
consistency boundary append are what stop a repeat. An unconditional append
retried after a lost reply can be saved twice. Use an expected version or a
condition to make retries safe: the second try then fails that check and
writes nothing.

When the connection closes before the store reads a reply, the store reads
the append's event ids back before it tries again, and returns the saved rows
when it finds them. A first try that commits after that read is not seen, so
an unconditional append can still be saved twice. An append that fails because
a range was attached a moment earlier did not commit, and the store tries it
again in a new transaction.

With the outbox on, the outbox row stores the source event id and is keyed
by position. The outbox is not partitioned. See
[Changing the layout of an existing outbox](OUTBOX_PATTERN.md#changing-the-layout-of-an-existing-outbox).

### Many ranges and locks

A read that cannot narrow by position, such as a stream read, opens every
range and locks each range table and its indexes until the transaction ends:
about seven locks for each events range and two for each tag range. Postgres
keeps these in one shared lock table sized by `max_locks_per_transaction`
(default 64) times the number of connections. When a schema has more than a
few dozen ranges and many connections read at once, raise
`max_locks_per_transaction` to about ten times the number of ranges, use a
larger `PartitionSize`, or archive old ranges.

### Archiving old ranges

Detach an old range with `DETACH PARTITION ... CONCURRENTLY`, which does not
block appends and reads on the other ranges. Run it outside a transaction,
once for each table:

```sql
ALTER TABLE lawndart.events DETACH PARTITION lawndart.events_p0 CONCURRENTLY;
ALTER TABLE lawndart.event_tags DETACH PARTITION lawndart.event_tags_p0 CONCURRENTLY;
```

Then keep or drop the detached tables. Reads no longer see those events.
Do not detach the range that holds the newest position or the ranges ahead
of it. A detached range is not created again.

## SQL Server

SQL Server uses one partition function and one partition scheme per bounded
context, shared by `events` and `event_tags`. The function is `RANGE RIGHT`
on `bigint`. The boundaries are `1`, `PartitionSize + 1`, `2 * PartitionSize + 1`,
and so on. A row past the last boundary lands in the last range, so an append
does not fail when the next range is not split yet. The scheme places every
range on `PRIMARY`.

Partition functions and schemes belong to the database, not to a schema.
The names include the schema and the events table:
`pf_{schema}_{events}_position` and `ps_{schema}_{events}_position`.
Two contexts in one database can both keep the short table name `events`.

With ranges off, `events` and `event_tags` are ordinary tables on `PRIMARY`.
`EnsurePartitionsAsync` does nothing. `streams`, `stream_tags`, `tags`,
`tenants`, `event_types`, snapshots, `schema_info`, the append fence, the
outbox, the inbox, and projection tables are never split by position.

`InitializeSchemaAsync` creates the first range and two empty ranges ahead,
then the procedure `ensure_event_partitions` in the context schema. The
procedure runs as its owner. The app login needs `EXECUTE` on it. Setup
grants that to `PUBLIC`. `VerifySchemaAsync` checks the partition function
and the partition scheme. It does not skip those checks. A missing function
or scheme is reported as itself.

An exclusive application lock means many nodes split
each boundary once. A call sets the scheme's next filegroup to `PRIMARY`.
The background check after an append splits only empty ranges. It stops at
the first boundary that already has rows, and it does not split later empty
boundaries past that one. Each split waits 200 milliseconds for its lock,
then backs off and tries again. When that still fails, the store logs one
warning and waits 30 seconds. It also logs one warning when the newest
position enters the last range.

A burst can write rows past the last boundary before those empty ranges
exist. Those rows sit in the last range. The background check stops there,
so the ranges after that boundary stay missing. `VerifySchemaAsync` reports
missing ranges from the first through the one that holds the newest position,
and it reports when that newest position still sits in the last range. When
many ranges are missing it names the first ones and how many more are missing.
It does not pass while a range is missing. `InitializeSchemaAsync` does not
report a hole and does not repair one. `EnsurePartitionsAsync` is the repair.
It creates every missing boundary from the first range through the two empty
ranges ahead, including a gap in the middle and a range that already holds
rows. That takes a schema lock and moves those rows, so run it when the
database is quiet.

The procedure carries the extended property `LawnDart:ensure_event_partitions:1`.
`VerifySchemaAsync` reads that property, the stamp, the function, the scheme,
and that the indexes are aligned on the scheme. Row compression is on `events`,
`event_tags`, and `stream_tags` unless
`RowCompressionOnEvents`, `RowCompressionOnEventTags`, or
`RowCompressionOnStreamTags` is false. A later open with a different choice
is rejected.

`MigrationConnectionString` is the setup connection. When it is null, the
app connection creates the tables and the procedure. Reads, appends, and
`EnsurePartitionsAsync` use the app connection.

A stream read cannot narrow by position, so it seeks `ix_events_stream` once
in each range. The default of 100,000,000 positions keeps that count small.

Table partitioning and row compression are in every edition since SQL Server
2016 Service Pack 1, including Standard and Express. An online rebuild of one
range needs Enterprise edition. Without it, that rebuild is offline. Parallel
query on partitioned tables is limited on Standard and Express. Correctness
does not depend on a parallel plan. The engine allows 15,000 partitions.

A 0.7.0-alpha.8 store normally sits in `dbo` and its events are format 6.
With `SchemaName` unset, `InitializeSchemaAsync` creates schema `lawndart`
when it is missing, then throws `InvalidOperationException` before the format
check. That schema create is outside the transaction, so an empty `lawndart`
schema can remain. The store tables are not changed. Set `SchemaName` to
`"dbo"` and initialize throws `IncompatibleEventStoreSchemaException` for
format 6. That check rolls back. The store tables are not changed. Recreate
the database to use this layout. A database created by this version with
`PositionPartitioning` set to false stays supported: plain tables, row
compression, and the procedure. Format stays 7.

## Changing the layout of an existing store

Three settings decide how a store lays out its events. They are fixed when
`InitializeSchemaAsync` first writes the store:

| Setting | Databases | What it decides |
| --- | --- | --- |
| `PositionPartitioning` | SQL Server, Postgres | Whether `events` and `event_tags` are split into ranges of global position |
| `PartitionSize` | SQL Server, Postgres | How many positions each range holds |
| `RowCompressionOnEvents`, `RowCompressionOnEventTags`, `RowCompressionOnStreamTags` | SQL Server | Whether those tables are row compressed |

Ranges and size are written to the `schema_info` stamp. Row compression is
not stamped. The store reads it from the indexes.

LawnDart does not copy events from one layout to another, and it does not
switch the layout when you change a setting. `InitializeSchemaAsync` and
`VerifySchemaAsync` refuse a stamp or a compression choice that does not
match, and they name this section. Appends and reads do not compare the
setting. Run verify before traffic so a wrong setting is caught first.

| Change | What the store does |
| --- | --- |
| Ranges on to off, or off to on | Initialize throws, and verify reports, the stamped choice and the process choice. Nothing is written. |
| A different `PartitionSize` with ranges on | The same refusal |
| Row compression on or off (SQL Server) | Initialize throws, and verify reports, that row compression does not match. The store does not rebuild the indexes. |

| Situation | Path |
| --- | --- |
| Any change, either database | A. Copy to a new store |
| SQL Server, and you accept a maintenance window on one database | B. Rebuild in place |
| Postgres | A. A table cannot become partitioned, or stop being partitioned, in place. |

Before you start:

1. Take a backup.
2. Write down the new `PositionPartitioning`, `PartitionSize`, and, on SQL Server, the three compression options.
3. Stop every writer. The copy has to end at one known newest position.
4. Let the outbox drain if you use it, so no message is still waiting to be sent.
   The outbox itself is recreated on its own. See
   [Changing the layout of an existing outbox](OUTBOX_PATTERN.md#changing-the-layout-of-an-existing-outbox).
5. Note the newest global position. The new store is right when it holds the same events and the same newest position.

### Path A. Copy to a new store

Create the new store beside the old one, copy every row with its original
values, then point the app at the new store. Keep the old store until the
new one is verified.

Use a new schema name (`SchemaName`) or a new database. Do not rename the
old schema. The partition function and scheme on SQL Server, and the
function bodies on Postgres, are named from the schema, so a renamed schema
fails verification.

The copy keeps `global_position`, `stream_key`, `version`, `tenant_key`,
`event_type_id`, `recorded_at`, and `event_id`. Projection checkpoints,
outbox rows, and snapshots refer to those numbers. It also keeps the ids in
`event_types`, `tenants`, and `tags`, because the event and tag rows store
the ids. Set the position sequence, and on SQL Server the stream key
sequence, above the highest copied value so the next append does not reuse
a number.

Do not copy `schema_info`. The new store writes its own stamp. On SQL
Server, do not copy `row_version` or `append_fence`. Do not copy the
partition function, the scheme, or the range tables. The new store creates
its own.

1. Run `InitializeSchemaAsync` on a store opened with the new settings and the new schema. It creates the tables, the stamp, and the procedure or function. It also adds the context's event names to `event_types` and the default tenant. The copy replaces `event_types` so the old ids are kept.
2. Set the position sequence just above the old newest position. With ranges on, call `EnsurePartitionsAsync` on the new store before the event rows go in. It creates every range up to that position and two more.
3. Copy the small tables, then streams, then `events`, then the tag tables. Copy `events` in position order, one batch at a time, and commit each batch.
4. Run `VerifySchemaAsync` on the new store and compare the counts below.
5. Point the app at the new schema or database and start it. The app must already know the event types, the same as any other store.

#### SQL Server

Replace `old_store` and `new_store` with the schema names. `events` has a
`row_version` column that cannot be written, so list the columns. Never
`SELECT *`.

```sql
DELETE FROM [new_store].[event_types];
SET IDENTITY_INSERT [new_store].[event_types] ON;
INSERT INTO [new_store].[event_types] ([id], [token])
SELECT [id], [token] FROM [old_store].[event_types];
SET IDENTITY_INSERT [new_store].[event_types] OFF;
DBCC CHECKIDENT (N'new_store.event_types', RESEED);

SET IDENTITY_INSERT [new_store].[tenants] ON;
INSERT INTO [new_store].[tenants] ([tenant_key], [tenant_id])
SELECT [tenant_key], [tenant_id] FROM [old_store].[tenants] WHERE [tenant_key] <> 0;
SET IDENTITY_INSERT [new_store].[tenants] OFF;
DBCC CHECKIDENT (N'new_store.tenants', RESEED);

SET IDENTITY_INSERT [new_store].[tags] ON;
INSERT INTO [new_store].[tags] ([tag_id], [tenant_key], [tag])
SELECT [tag_id], [tenant_key], [tag] FROM [old_store].[tags];
SET IDENTITY_INSERT [new_store].[tags] OFF;
DBCC CHECKIDENT (N'new_store.tags', RESEED);

INSERT INTO [new_store].[streams]
    ([stream_key], [tenant_key], [stream_id], [aggregate_type], [aggregate_id],
     [current_version], [last_global_position], [created_at], [last_event_at],
     [event_count], [status])
SELECT [stream_key], [tenant_key], [stream_id], [aggregate_type], [aggregate_id],
     [current_version], [last_global_position], [created_at], [last_event_at],
     [event_count], [status]
FROM [old_store].[streams];

INSERT INTO [new_store].[stream_tags] ([tag_id], [stream_key])
SELECT [tag_id], [stream_key] FROM [old_store].[stream_tags];

DECLARE @nextPosition bigint = (SELECT ISNULL(MAX([global_position]), 0) + 1 FROM [old_store].[events]);
DECLARE @nextStream bigint = (SELECT ISNULL(MAX([stream_key]), 0) + 1 FROM [old_store].[streams]);
DECLARE @positionSql nvarchar(300) = N'ALTER SEQUENCE [new_store].[event_position] RESTART WITH ' + CAST(@nextPosition AS nvarchar(20));
DECLARE @streamSql nvarchar(300) = N'ALTER SEQUENCE [new_store].[stream_key_sequence] RESTART WITH ' + CAST(@nextStream AS nvarchar(20));
EXEC (@positionSql);
EXEC (@streamSql);
```

`streams.stream_key` is not an identity column. The sequence
`stream_key_sequence` hands out the next key. `DBCC CHECKIDENT` with
`RESEED` and no new value sets the next identity to one past the highest id
already in the table. `NORESEED` only reports the current value.
`DBCC CHECKIDENT` needs `ALTER` permission on the table.

`EXEC` of a sequence change needs the text in a variable. A cast written
inside the `EXEC` parentheses is rejected.

Call `EnsurePartitionsAsync` when the new store has ranges on. Then copy
events. Repeat the batch until the newest position is covered.

```sql
DECLARE @from bigint = 1, @to bigint = 1000000;

INSERT INTO [new_store].[events]
    ([global_position], [stream_key], [version], [recorded_at], [event_type_id],
     [schema_version], [partition_hash], [codec_id], [tenant_key], [event_id],
     [payload], [metadata], [tags])
SELECT [global_position], [stream_key], [version], [recorded_at], [event_type_id],
     [schema_version], [partition_hash], [codec_id], [tenant_key], [event_id],
     [payload], [metadata], [tags]
FROM [old_store].[events]
WHERE [global_position] BETWEEN @from AND @to
ORDER BY [global_position];

INSERT INTO [new_store].[event_tags] ([tag_id], [global_position], [event_type_id])
SELECT [tag_id], [global_position], [event_type_id]
FROM [old_store].[event_tags]
WHERE [global_position] BETWEEN @from AND @to
ORDER BY [global_position];
```

If you skip `EnsurePartitionsAsync` before the copy, every row lands in the
last range. A later call moves those rows under a schema lock. Copy every
tenant, not only `default`. `events_readable` and the grants come from
`InitializeSchemaAsync`. Grant the app login on the new schema as you did
on the old one.

#### Postgres

Replace `old_store` and `new_store` with the schema names. The columns are
in the same order on a partitioned table and a plain table, so `SELECT *`
keeps them.

```sql
DELETE FROM new_store.event_types;
INSERT INTO new_store.event_types OVERRIDING SYSTEM VALUE
SELECT * FROM old_store.event_types;
SELECT setval(pg_get_serial_sequence('new_store.event_types', 'id'),
              (SELECT max(id) FROM new_store.event_types));

INSERT INTO new_store.tenants SELECT * FROM old_store.tenants WHERE tenant_key <> 0;
SELECT setval(
    pg_get_serial_sequence('new_store.tenants', 'tenant_key'),
    GREATEST(COALESCE((SELECT max(tenant_key) FROM new_store.tenants), 1), 1),
    COALESCE((SELECT max(tenant_key) FROM new_store.tenants), 0) > 0);

INSERT INTO new_store.tags OVERRIDING SYSTEM VALUE SELECT * FROM old_store.tags;
SELECT setval(pg_get_serial_sequence('new_store.tags', 'tag_id'),
              (SELECT max(tag_id) FROM new_store.tags));

INSERT INTO new_store.streams OVERRIDING SYSTEM VALUE SELECT * FROM old_store.streams;
SELECT setval(pg_get_serial_sequence('new_store.streams', 'stream_key'),
              (SELECT max(stream_key) FROM new_store.streams));
INSERT INTO new_store.stream_tags SELECT * FROM old_store.stream_tags;

SELECT setval('new_store.event_position',
              (SELECT max(global_position) FROM old_store.events), true);
```

`event_types.id`, `tags.tag_id`, and `streams.stream_key` are
`GENERATED ALWAYS` identity columns. The insert is refused without
`OVERRIDING SYSTEM VALUE`. `tenants.tenant_key` is `GENERATED BY DEFAULT`.
Key 0, the default tenant, is already in the new store, so the copy skips
it. When that is the only tenant, `max(tenant_key)` is 0 and `setval` of 0
is rejected. The statement above leaves the next tenant key at 1 in that
case, and one past the highest copied key otherwise.

An identity does not move when you insert explicit ids. Without `setval`
the next tag or stream reuses an id.

The wake-up channel is `ld_` plus the schema name. A new schema uses a new
channel. Listeners on the old schema do not wake for appends on the new one.
The copy does not move the channel.

Call `EnsurePartitionsAsync` when the new store has ranges on. A row whose
position has no range yet is refused. Then:

```sql
INSERT INTO new_store.events
SELECT * FROM old_store.events
WHERE global_position BETWEEN 1 AND 1000000
ORDER BY global_position;

INSERT INTO new_store.event_tags
SELECT * FROM old_store.event_tags
WHERE global_position BETWEEN 1 AND 1000000
ORDER BY global_position;

ANALYZE new_store.events;
ANALYZE new_store.event_tags;
ANALYZE new_store.streams;
ANALYZE new_store.stream_tags;
```

Repeat the inserts until the newest position is covered. Each range table
is created with the store's own storage settings. Do not create range
tables by hand.

#### Check the copy

```sql
SELECT COUNT(*), MIN(global_position), MAX(global_position) FROM new_store.events;
SELECT COUNT(*) FROM new_store.event_tags;
SELECT COUNT(*), SUM(event_count), MAX(current_version) FROM new_store.streams;
SELECT tenant_key, COUNT(*) FROM new_store.events GROUP BY tenant_key;
```

Run the same statements on the old store. Then `VerifySchemaAsync` on the
new store, and read a stream, a tag, a type, and, when tenants share the
store, all tenants.

### Path B. Rebuild in place (SQL Server only)

The tables stay where they are. The rebuild rewrites `events` and
`event_tags` while the app is stopped. An offline rebuild holds a schema
lock for the whole run, so reads and appends wait. An online rebuild
(`ONLINE = ON`) is not in every edition. Stop the app for either. The
rebuild writes a full copy of each index to the log and needs space for
that copy.

`VerifySchemaAsync` accepts the result when the stamp, the indexes, the
partition function and scheme, and the procedure match a fresh store with
the new settings. `InitializeSchemaAsync` replaces
`ensure_event_partitions` with the body for those settings. It does not
move rows and it does not switch the layout by itself.

Names: `pf_{schema}_{events table}_position` and
`ps_{schema}_{events table}_position`. For schema `dbo` and table `events`
that is `pf_dbo_events_position` and `ps_dbo_events_position`.

#### Row compression

Rebuild every index. `ROW` turns compression on. `NONE` turns it off. The
store checks `events`, `event_tags`, and `stream_tags`, so all three tables
are in the statement. The stamp does not change. Set the three options to
match, then `InitializeSchemaAsync`, `EnsurePartitionsAsync`, and
`VerifySchemaAsync`.

```sql
ALTER INDEX ALL ON [dbo].[events] REBUILD WITH (DATA_COMPRESSION = NONE);
ALTER INDEX ALL ON [dbo].[event_tags] REBUILD WITH (DATA_COMPRESSION = NONE);
ALTER INDEX ALL ON [dbo].[stream_tags] REBUILD WITH (DATA_COMPRESSION = NONE);
```

A rebuild of the clustered index alone leaves the other indexes as they
were.

#### Ranges on to off

Rebuild both tables and every index onto `PRIMARY`. Keep the compression
you want. With `Tenancy.Shared`, `ix_events_tenant` is present and has to
move with the others. A clustered rebuild does not move the other indexes,
so each index has its own statement. The keys stay as they are.

```sql
CREATE UNIQUE CLUSTERED INDEX [pk_events] ON [dbo].[events] ([global_position])
    WITH (DROP_EXISTING = ON, DATA_COMPRESSION = ROW) ON [PRIMARY];
CREATE NONCLUSTERED INDEX [ix_events_stream] ON [dbo].[events] ([stream_key], [version])
    INCLUDE ([event_type_id], [schema_version], [codec_id], [recorded_at])
    WITH (DROP_EXISTING = ON, DATA_COMPRESSION = ROW) ON [PRIMARY];
CREATE NONCLUSTERED INDEX [ix_events_type] ON [dbo].[events] ([event_type_id], [global_position])
    WITH (DROP_EXISTING = ON, DATA_COMPRESSION = ROW) ON [PRIMARY];
CREATE NONCLUSTERED INDEX [ix_events_tenant] ON [dbo].[events] ([tenant_key], [global_position])
    WITH (DROP_EXISTING = ON, DATA_COMPRESSION = ROW) ON [PRIMARY];
CREATE UNIQUE CLUSTERED INDEX [pk_event_tags] ON [dbo].[event_tags] ([tag_id], [global_position])
    WITH (DROP_EXISTING = ON, DATA_COMPRESSION = ROW) ON [PRIMARY];
CREATE NONCLUSTERED INDEX [ix_event_tags_type] ON [dbo].[event_tags] ([tag_id], [event_type_id], [global_position])
    WITH (DROP_EXISTING = ON, DATA_COMPRESSION = ROW) ON [PRIMARY];
```

`ix_events_tenant` is only there for `Tenancy.Shared`. Omit that statement
when the index is not in the store.

Update the stamp, set `PositionPartitioning` to false, and run
`InitializeSchemaAsync`, `EnsurePartitionsAsync`, and `VerifySchemaAsync`.

```sql
UPDATE [dbo].[schema_info]
SET [partitioning] = 0, [partition_size] = NULL, [updated_at] = SYSUTCDATETIME()
WHERE [component] = N'events';
```

The old function and scheme are not checked when ranges are off. Drop them
when nothing uses them: `DROP PARTITION SCHEME`, then
`DROP PARTITION FUNCTION`.

#### Ranges off to on, or a different size

A different size uses the same steps. The boundaries live in the partition
function. Turn ranges off first when a function is already there, drop it,
then create the new one.

The first boundaries are `1`, `PartitionSize + 1`, and `2 * PartitionSize + 1`.
The numbers below are the default size, 100,000,000.

```sql
CREATE PARTITION FUNCTION [pf_dbo_events_position] (BIGINT)
    AS RANGE RIGHT FOR VALUES (1, 100000001, 200000001);
CREATE PARTITION SCHEME [ps_dbo_events_position]
    AS PARTITION [pf_dbo_events_position] ALL TO ([PRIMARY]);
```

Rebuild the indexes with the same statements as ranges on to off, and end
each one with `ON [ps_dbo_events_position] ([global_position])` instead of
`ON [PRIMARY]`. Move the clustered index first.

```sql
UPDATE [dbo].[schema_info]
SET [partitioning] = 1, [partition_size] = 100000000, [updated_at] = SYSUTCDATETIME()
WHERE [component] = N'events';
```

Set `PositionPartitioning` and `PartitionSize` and run
`InitializeSchemaAsync`. Every row still sits in the last range. Call
`EnsurePartitionsAsync` while the app is stopped. It creates each missing
range and moves the rows. Run `VerifySchemaAsync` again.

### After the change

Projection checkpoints keep working when positions were kept, which these
steps do. If a copy used another method and positions changed, every
checkpoint above the new newest position is wrong. `RebuildAsync` clears
the checkpoint and the stored views on a single node, and the projection
reads from the start. A subscription that saved a position in your own code
has the same rule: keep the positions and it resumes on the new store.

Snapshots are a cache. Leave the new snapshot tables empty, or copy them
only when positions and stream keys were kept.

Drain the outbox before the copy. A pending row stores the global position
and the stream id. Copy pending rows only when you must, and keep them as
they are. Copy the inbox when a message id from before the change must
still be recognized.

Keep the old store, and do not write to it, until the new one has run for
as long as you need. Then drop it.

## Related

- [Postgres hosting](POSTGRES_HOSTING.md)
- [Postgres event store](packages/eventsourcing-postgres.md)
- [Schema initialization](SCHEMA_INITIALIZATION.md)
- [Stream IDs](STREAM_IDS.md)
