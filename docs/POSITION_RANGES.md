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
  ranges turned the other way, or with a different size, is rejected. Drop
  and recreate the schema to change the layout.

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

With the outbox on, the outbox row id is the source event id, so that id is
still unique in the whole schema for published events. See
[Backend differences](BACKEND_DIFFERENCES.md).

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

A format 7 database created before these ranges, including one whose stamp
says ranges are off and whose tables are not row compressed, is refused.
Recreate the database. A database created with `PositionPartitioning` set to
false after this layout exists is a supported layout: plain tables, row
compression, and the procedure. Format stays 7.

## Related

- [Postgres hosting](POSTGRES_HOSTING.md)
- [Postgres event store](packages/eventsourcing-postgres.md)
- [Schema initialization](SCHEMA_INITIALIZATION.md)
- [Stream IDs](STREAM_IDS.md)
