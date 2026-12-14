# SQL Server tables

The SQL Server packages create the tables, indexes, sequences, view, and procedure on this page. The default context keeps them in the schema `lawndart`. Any other context uses its own name as the schema. Set `SchemaName` to choose another schema. Run the setup calls in [Schema initialization](SCHEMA_INITIALIZATION.md).

Names below are the defaults. When the events table is not `events`, the event store uses `event_tags_{table}`, `event_types_{table}`, `tags_{table}`, and `{table}_readable`. When the streams table is not `streams`, stream tags are `{streams}_tags`. Snapshot names that are still the defaults become `dcb_snapshots_{events}` and `event_snapshots_{events}`.

A column with no collation in these tables uses the database collation. The scripts declare `DATETIME2` with no precision. SQL Server stores that as `DATETIME2(7)`. `ROWVERSION` is the catalog type `timestamp`.

## schema_info

One row per component. The event store, the outbox, the inbox, and the projection stores share this table. Whichever setup runs first creates it. The others leave the columns as they are.

| Column | Type | Null | Notes |
|---|---|---|---|
| `component` | `NVARCHAR(128)` | no | Collation `Latin1_General_100_BIN2`. Clustered primary key `pk_schema_info`. |
| `format` | `INT` | no | Format number for that component. |
| `partition_count` | `INT` | no | Written as 0. |
| `partitioning` | `BIT` | no | See the stamps below. |
| `updated_at` | `DATETIME2(7)` | no | `SYSUTCDATETIME()` at insert. |
| `partition_size` | `BIGINT` | yes | Set for the event store when position ranges are on. Null otherwise. |

Format is 7 for every component this release writes.

| Component | Who writes it | `partitioning` | `partition_size` |
|---|---|---|---|
| Events table name (`events`) | `SqlServerEventStore.InitializeSchemaAsync` | 1 when position ranges are on, 0 when they are off | `PartitionSize` when ranges are on, otherwise null |
| `outbox` | The event store setup, or `SqlServerOutboxWriter.InitializeSchemaAsync` | 0 | null |
| `inbox` | `SqlServerInboxStore.InitializeSchemaAsync` | 0 | null |
| `projections` | `SqlProjectionStore.InitializeSchemaAsync`, or the view or checkpoint setup | 0 | null |

Snapshot tables have no row here.

## Event store

`SqlServerEventStore.InitializeSchemaAsync` creates the objects in this section, the outbox table, and the snapshot tables. It also inserts the `events` and `outbox` stamps.

`global_position` values come from the sequence `event_position`. `streams.stream_key` values come from `stream_key_sequence`. A dynamic consistency boundary event stores `stream_key` 0 and has no `streams` row. See [Stream IDs](STREAM_IDS.md#dcb).

### events

One row per stored event. Clustered on `global_position` so a catch-up read walks that order. Payload and metadata rules are on the [SQL Server event store](packages/eventsourcing-sqlserver.md#payload-layout) page.

| Column | Type | Null |
|---|---|---|
| `global_position` | `BIGINT` | no |
| `stream_key` | `BIGINT` | no |
| `version` | `BIGINT` | no |
| `recorded_at` | `DATETIME2(7)` | no |
| `event_type_id` | `INT` | no |
| `schema_version` | `INT` | no |
| `partition_hash` | `INT` | no |
| `codec_id` | `TINYINT` | no |
| `tenant_key` | `INT` | no |
| `event_id` | `UNIQUEIDENTIFIER` | no |
| `row_version` | `ROWVERSION` | no |
| `payload` | `VARBINARY(MAX)` | no |
| `metadata` | `VARBINARY(MAX)` | yes |
| `tags` | `NVARCHAR(MAX)` | yes |

Primary key `pk_events`, clustered on `global_position`. `event_id` has no unique index. See [Backend differences](BACKEND_DIFFERENCES.md).

Other indexes:

- `ix_events_stream` on (`stream_key`, `version`), including `event_type_id`, `schema_version`, `codec_id`, and `recorded_at`. Not unique.
- `ix_events_type` on (`event_type_id`, `global_position`).
- `ix_events_tenant` on (`tenant_key`, `global_position`). Created when `Tenancy` is `Shared`.

`row_version` is the commit horizon. See [the events table section](packages/eventsourcing-sqlserver.md#events-table).

### event_tags

One row per tag on an event. Tag text lives in `tags`. Queries use this table. See [Tagging](TAGGING.md).

| Column | Type | Null |
|---|---|---|
| `tag_id` | `BIGINT` | no |
| `global_position` | `BIGINT` | no |
| `event_type_id` | `INT` | no |

Primary key `pk_event_tags`, clustered on (`tag_id`, `global_position`).

`ix_event_tags_type` on (`tag_id`, `event_type_id`, `global_position`).

### event_types

Event name to id. The store caches both directions.

| Column | Type | Null | Notes |
|---|---|---|---|
| `id` | `INT` | no | `IDENTITY(1, 1)`. Clustered primary key `pk_event_types`. |
| `token` | `NVARCHAR(500)` | no | Collation `Latin1_General_100_BIN2`. Unique constraint `ux_event_types_token`. |

### tags

One row per tag text per tenant.

| Column | Type | Null | Notes |
|---|---|---|---|
| `tag_id` | `BIGINT` | no | `IDENTITY(1, 1)`. Clustered primary key `pk_tags`. |
| `tenant_key` | `INT` | no | |
| `tag` | `NVARCHAR(256)` | no | Collation `Latin1_General_100_BIN2`. Check `ck_tags_tag`: `tag <> N''`. |

Unique constraint `ux_tags_tag` on (`tag`, `tenant_key`).

### streams

One row per stream. The dynamic consistency boundary stream is not in this table.

| Column | Type | Null | Notes |
|---|---|---|---|
| `stream_key` | `BIGINT` | no | Clustered primary key `pk_streams`. |
| `tenant_key` | `INT` | no | |
| `stream_id` | `NVARCHAR(255)` | no | Collation `Latin1_General_100_BIN2`. |
| `aggregate_type` | `NVARCHAR(100)` | no | Collation `Latin1_General_100_BIN2`. |
| `aggregate_id` | `UNIQUEIDENTIFIER` | yes | |
| `current_version` | `BIGINT` | no | |
| `last_global_position` | `BIGINT` | no | |
| `created_at` | `DATETIME2(7)` | no | |
| `last_event_at` | `DATETIME2(7)` | no | |
| `event_count` | `BIGINT` | no | |
| `status` | `NVARCHAR(20)` | no | Default constraint `df_streams_status`, `N'Active'`. |

Unique constraint `ux_streams_tenant_stream` on (`tenant_key`, `stream_id`).

`ix_streams_aggregate_type` on (`aggregate_type`, `stream_id`). `ix_streams_stream_id` on (`stream_id`).

### stream_tags

One row per tag on a stream.

| Column | Type | Null |
|---|---|---|
| `tag_id` | `BIGINT` | no |
| `stream_key` | `BIGINT` | no |

Primary key `pk_stream_tags`, clustered on (`tag_id`, `stream_key`). This table is always on `PRIMARY`. It is not split into position ranges.

`ix_stream_tags_stream` on (`stream_key`, `tag_id`).

### tenants

Tenant text to `tenant_key`. See [Tenancy](TENANCY.md).

| Column | Type | Null | Notes |
|---|---|---|---|
| `tenant_key` | `INT` | no | `IDENTITY(1, 1)`. Clustered primary key `pk_tenants`. |
| `tenant_id` | `NVARCHAR(100)` | no | Collation `Latin1_General_100_BIN2`. Check `ck_tenants_tenant_id`: `tenant_id <> N''`. |

Unique constraint `ux_tenants_tenant_id` on `tenant_id`.

Setup inserts `tenant_key` 0 and `tenant_id` `default` when that key is missing. Key 0 is that reserved row.

### append_fence

One row for the life of an append transaction. The row is deleted in the same batch. The transaction still holds the rowversion until it commits.

| Column | Type | Null | Notes |
|---|---|---|---|
| `id` | `BIGINT` | no | `IDENTITY(1, 1)`. Clustered primary key `pk_append_fence`. |
| `fence_version` | `ROWVERSION` | no | |

### Sequences

Both are `BIGINT`, start at 1, increment by 1, cache 1000.

| Name | Purpose |
|---|---|
| `event_position` | Next `global_position`. |
| `stream_key_sequence` | Next `streams.stream_key`. |

### events_readable

View `{events table}_readable`. For the default table that is `events_readable`. It shows the stream id text, the tenant id, and the event name.

| Column | Type | Source |
|---|---|---|
| `stream_id` | `NVARCHAR` | `streams.stream_id`, or `dcb` / `{tenant}:dcb` when `stream_key` is 0 |
| `version` | `BIGINT` | `events.version` |
| `global_position` | `BIGINT` | `events.global_position` |
| `stream_key` | `BIGINT` | `events.stream_key` |
| `tenant_key` | `INT` | `events.tenant_key` |
| `tenant_id` | `NVARCHAR(100)` | `tenants.tenant_id` |
| `event_type_id` | `INT` | `events.event_type_id` |
| `event_type` | `NVARCHAR(500)` | `event_types.token` |
| `event_json` | `VARCHAR(MAX)` | `CAST(events.payload AS VARCHAR(MAX))` |
| `schema_version` | `INT` | `events.schema_version` |
| `codec_id` | `TINYINT` | `events.codec_id` |
| `tags` | `NVARCHAR(MAX)` | `events.tags` |
| `metadata` | `VARCHAR(MAX)` | `CAST(events.metadata AS VARCHAR(MAX))` |
| `recorded_at` | `DATETIME2(7)` | `events.recorded_at` |
| `partition_hash` | `INT` | `events.partition_hash` |
| `event_id` | `UNIQUEIDENTIFIER` | `events.event_id` |

```sql
SELECT event_json, event_type, event_type_id, schema_version, codec_id
FROM lawndart.events_readable;
```

### Position ranges and compression

When `PositionPartitioning` is null or true, `events` and `event_tags` (and their indexes) sit on one `RANGE RIGHT` partition scheme. `stream_tags` stays on `PRIMARY`. The function and the scheme belong to the database. The default names are `pf_lawndart_events_position` and `ps_lawndart_events_position`. Setup creates the function with boundaries `1`, `PartitionSize + 1`, and `2 * PartitionSize + 1`. The default `PartitionSize` is 100,000,000. Later splits add boundaries. Range rules are in [Position ranges](POSITION_RANGES.md).

The procedure `ensure_event_partitions` is created either way. It runs as its owner. Setup grants `EXECUTE` to `public` and writes the extended property `LawnDart:ensure_event_partitions:1` with value `1`. With ranges off, the procedure returns without splitting.

`RowCompressionOnEvents`, `RowCompressionOnEventTags`, and `RowCompressionOnStreamTags` default to true. Each one turns row compression on for that table and its indexes. Set one to false to create that table without row compression.

`schema_info` records the choice on the events row: `partitioning`, `partition_size`, and `partition_count` 0. A later open with the other choice throws `InvalidOperationException` and changes nothing. See [Changing the layout](POSITION_RANGES.md#changing-the-layout-of-an-existing-store).

## Outbox

Table `outbox`. The event store setup creates it. `SqlServerOutboxWriter.InitializeSchemaAsync` creates it when the outbox is set up on its own. Rows are written when `EnableOutbox` is true. See [Outbox](OUTBOX_PATTERN.md).

| Column | Type | Null | Notes |
|---|---|---|---|
| `global_position` | `BIGINT` | no | Clustered primary key `pk_outbox`. |
| `event_id` | `UNIQUEIDENTIFIER` | no | No unique index. |
| `event_type` | `NVARCHAR(500)` | no | |
| `schema_version` | `INT` | no | |
| `codec_id` | `TINYINT` | no | |
| `payload` | `VARBINARY(MAX)` | no | |
| `metadata` | `NVARCHAR(MAX)` | no | |
| `created_at` | `DATETIME2(7)` | no | |
| `processed_at` | `DATETIME2(7)` | yes | |
| `attempts` | `INT` | no | |
| `last_error` | `NVARCHAR(MAX)` | yes | |
| `last_attempt_at` | `DATETIME2(7)` | yes | |
| `stream_id` | `NVARCHAR(500)` | no | |
| `dead_lettered_at` | `DATETIME2(7)` | yes | |
| `claimed_until` | `DATETIME2(7)` | yes | |
| `published_to` | `BIGINT` | no | Default constraint `df_outbox_published_to`, `0`. |

`ix_outbox_pending` on `global_position`, filtered to `processed_at IS NULL AND dead_lettered_at IS NULL`.

`ix_outbox_sent` on `processed_at`, filtered to `processed_at IS NOT NULL`.

## Inbox

Table `inbox`, from `SqlServerInboxStore.InitializeSchemaAsync`. The table name defaults to `inbox`.

| Column | Type | Null | Notes |
|---|---|---|---|
| `id` | `BIGINT` | no | `IDENTITY(1, 1)`. Clustered primary key `pk_inbox`. |
| `message_id` | `NVARCHAR(256)` | no | Unique constraint `ux_inbox_message_id`. |
| `processed_at` | `DATETIMEOFFSET(7)` | yes | |
| `claimed_at` | `DATETIMEOFFSET(7)` | yes | |

`ix_inbox_processed_at` on `processed_at`.

## Snapshots

`SqlServerEventStore.InitializeSchemaAsync` creates these tables. `SqlServerSnapshotStore.InitializeSchemaAsync` creates them when the names are missing. An existing table is left as it is. There is no format stamp and no schema exception for these tables. See [Snapshots](SNAPSHOTS.md).

### dcb_snapshots

| Column | Type | Null | Notes |
|---|---|---|---|
| `dcb_id` | `CHAR(64)` | no | Collation `Latin1_General_BIN`. Clustered primary key `pk_dcb_snapshots`. |
| `global_position` | `BIGINT` | no | |
| `taken_at` | `DATETIME2(7)` | no | |
| `state_type` | `NVARCHAR(512)` | no | |
| `state_data` | `VARBINARY(MAX)` | no | |
| `tags` | `NVARCHAR(MAX)` | yes | |
| `consistency_marker` | `VARBINARY(512)` | yes | |
| `checksum` | `CHAR(64)` | no | Collation `Latin1_General_BIN`. |

### event_snapshots

| Column | Type | Null | Notes |
|---|---|---|---|
| `stream_key` | `BIGINT` | no | Clustered primary key `pk_event_snapshots`. |
| `version` | `BIGINT` | no | |
| `global_position` | `BIGINT` | no | |
| `taken_at` | `DATETIME2(7)` | no | |
| `state_type` | `NVARCHAR(512)` | no | |
| `state_data` | `VARBINARY(MAX)` | no | |
| `checksum` | `CHAR(64)` | no | Collation `Latin1_General_BIN`. |

## Projection tables

`InitializeSqlProjectionStoresAsync`, `SqlProjectionStore.InitializeSchemaAsync`, `SqlViewStore.InitializeSchemaAsync`, and `SqlCheckpointStore.InitializeSchemaAsync` create both tables and the `projections` stamp. The default schema is `lawndart` for the default context and the context name otherwise. See [SQL Server projections](packages/projections-lightweight-sqlserver.md).

### projection_views

| Column | Type | Null |
|---|---|---|
| `projection_type` | `NVARCHAR(200)` | no |
| `instance_id` | `NVARCHAR(500)` | no |
| `view_data` | `NVARCHAR(MAX)` | no |
| `checkpoint` | `BIGINT` | no |
| `last_updated` | `DATETIME2(7)` | no |

Primary key `pk_projection_views`, clustered on (`projection_type`, `instance_id`).

`ix_projection_views_type_updated` on (`projection_type`, `last_updated DESC`).

### projection_checkpoints

| Column | Type | Null | Notes |
|---|---|---|---|
| `projection_type` | `NVARCHAR(200)` | no | |
| `node_id` | `INT` | no | |
| `last_position` | `BIGINT` | no | |
| `last_updated` | `DATETIME2(7)` | no | |
| `total_events` | `BIGINT` | no | Default 0, with a system-generated constraint name. |
| `leader_epoch` | `BIGINT` | no | Default constraint `df_projection_checkpoints_leader_epoch`, `0`. |

Primary key `pk_projection_checkpoints`, clustered on (`projection_type`, `node_id`).

`DeleteCheckpointAsync` sets `last_position` to -1, sets `total_events` to 0, and adds 1 to `leader_epoch`. The row stays. A save from a copy that started with an older epoch throws `ProjectionLeadershipLostException`. See [SQL Server projections](packages/projections-lightweight-sqlserver.md).

## Earlier layout

Setup reads the stamp, then refuses a database it cannot open. Nothing is changed.

| Component | Exception | What to do |
|---|---|---|
| Event store | `IncompatibleEventStoreSchemaException` | Drop and recreate the store tables. Back up first. |
| Event store, position ranges or row compression only | `InvalidOperationException` | Keep the rows and follow [Position ranges](POSITION_RANGES.md#changing-the-layout-of-an-existing-store), or recreate the database. |
| Outbox | `IncompatibleOutboxSchemaException` | Recreate the outbox table. |
| Inbox | `IncompatibleInboxSchemaException` | Recreate the inbox table. |
| Projections | `IncompatibleProjectionSchemaException` | Recreate the projection tables. Views rebuild from the event log. |

The calls and the order are in [Schema initialization](SCHEMA_INITIALIZATION.md).
