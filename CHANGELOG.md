# Changelog

All notable changes to LawnDart are documented in this file.

Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and
versioning follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

While the version is below `1.0.0`, a **minor** bump may contain breaking
changes to the public API.

## [Unreleased]

## [0.8.0-alpha.1] - 2026-12-14

This release is SQL Server first. SQL Server and Postgres event stores use the new table layouts and schema format 7. Stream ids and tags are typed. Tenancy scopes a query. Each tenant has one fixed dynamic consistency boundary stream. The outbox primary key is the position. The SQL Server inbox and the SQL Server projection tables use the new layouts. SQL Server events can be split into position ranges. `LawnDart.Cli` is the `lawndart` tool. The build kit targets LawnDart 0.8.

A 0.7.0-alpha.8 SQL Server store normally sits in `dbo`. With `SchemaName` unset, `InitializeSchemaAsync` creates schema `lawndart` when it is missing, then throws `InvalidOperationException` and tells you to set `SchemaName` to `"dbo"` or to recreate. That check runs before the format check. The schema create is outside the transaction, so an empty `lawndart` schema can remain. The store tables are not changed. With `SchemaName` set to `"dbo"`, a format 6 event store throws `IncompatibleEventStoreSchemaException`, in `LawnDart.EventSourcing.SqlServer.EventStore`. That check rolls back, so the store tables are not changed. No rows are copied. Drop the tables and create them again. The outbox throws `IncompatibleOutboxSchemaException`, in `LawnDart.EventSourcing.SqlServer.Outbox`. The inbox throws `IncompatibleInboxSchemaException`, in `LawnDart.Messaging.SqlServer`. Projections throw `IncompatibleProjectionSchemaException`, in `LawnDart.Projections.Lightweight.SqlServer`. A Postgres event store at format 1 throws `IncompatibleEventStoreSchemaException`, in `LawnDart.EventSourcing.Postgres.EventStore`. A format 1 outbox throws `IncompatibleOutboxSchemaException`, in `LawnDart.EventSourcing.Postgres.Outbox`. The Postgres inbox stays at format 1. Postgres projection tables stay as they are. The steps are in [Upgrading from an earlier release](docs/packages/eventsourcing-sqlserver.md#upgrading-from-an-earlier-release), [Earlier layout](docs/SQL_SERVER_TABLES.md#earlier-layout), and [Earlier SQL Server layout](docs/SCHEMA_INITIALIZATION.md#earlier-sql-server-layout).

Upgrading from 0.7.0-alpha.8 and earlier:

- `StreamId` and `Tag` are typed, with no implicit conversion from or to `string`.
- `AppendOutcomeUnknownException` moved from `LawnDart.EventSourcing.Postgres.EventStore` to `LawnDart.EventStore` in the `LawnDart` package.
- SQL Server and Postgres event stores, and both outbox tables, are schema format 7. The SQL Server default schema is `lawndart`.
- Event ids are not unique, and `EventAlreadyAppendedException` is removed.
- Every dynamic consistency boundary append writes one fixed stream per tenant, `dcb` or `{tenantId}:dcb`.
- In `Tenancy.Shared`, an unscoped query is rejected.
- On `SqlServerEventStoreOptions`, `EventStoreTableName`, `StreamRegistryTableName`, `SqlSubscriptionBatchSize`, and `SqlSubscriptionPollInterval` are removed.
- The outbox primary key is the position, and `IOutboxWriter` methods take that position.
- The SQL Server inbox and projection tables have a new layout, stamped format 7.
- Stream ids and tenant ids are case sensitive on SQL Server.

### Changed

- The build kit covers Postgres, tenancy, and schema setup. It includes a slice field reference, a human getting-started page, and `lawndart kit init`. `python3 tools/check-build-kit.py` checks skill excerpts, links, slice files, and the skill count.
- Breaking: SQL Server projection tables are `projection_views` and `projection_checkpoints`. The default schema is `lawndart` for the default context and the context name otherwise. Pass `schemaName: "dbo"` to keep `dbo`. `projection_checkpoints.leader_epoch` starts at 0. Format 7 is stamped in `schema_info` with component `projections`. An earlier layout, including `ProjectionViews` or `ProjectionCheckpoints` with no format 7 stamp, throws `IncompatibleProjectionSchemaException` and changes nothing. Recreate the projection tables. Views rebuild from the event log. `AddSqlProjectionStores` registers one `SqlProjectionStore` as the view store and the checkpoint store. A flush writes the views and the checkpoint in one transaction. A rebuild resets the checkpoint and deletes the views in one transaction, checkpoint first. `DeleteCheckpointAsync` sets `last_position` to -1, sets `total_events` to 0, and adds 1 to `leader_epoch`. It does not delete the row. One copy runs each projection for each node number unless `EnableSingleRunnerLock` is false. That copy holds a session application lock and stores a higher `leader_epoch`. A save from a copy that started with an older epoch throws `ProjectionLeadershipLostException` and writes nothing. The lock tries again when opening its connection fails while SQL Server is starting, and after the connection is open only a `SqlException` is tried again.
- Breaking: the SQL Server inbox table has a new layout. The clustered primary key is `id`. `message_id` is `NVARCHAR(256)` with a unique nonclustered index. `processed_at` and `claimed_at` are `DATETIMEOFFSET(7)`. The default table name is `inbox`. Format 7 is stamped in `schema_info` with component `inbox`. An earlier format, including the extended property `LawnDart_InboxSchemaFormat`, throws `IncompatibleInboxSchemaException`. Recreate the inbox table. `PurgeExpiredAsync` deletes expired rows in batches of 1000. A row another session has locked stays until a later call. A claimed row stays.
- The SQL performance check runs `check --size 1M --cases ci`. That list leaves out `outbox sweep 1000` and `outbox steady size`. `--cases outbox` still runs both.
- A SQL Server row compression mismatch throws `InvalidOperationException` and names `docs/POSITION_RANGES.md`.
- Breaking: SQL Server `events` and `event_tags` are split by global position when `PositionPartitioning` is null or true (the default for `Tenancy.Single` and `Tenancy.Shared`). `PartitionSize` defaults to 100,000,000 positions. The format 7 stamp records `partitioning` and `partition_size`. A store from 0.7.0-alpha.8 is format 6 and normally sits in `dbo`. With `SchemaName` unset, initialize throws `InvalidOperationException` before the format check. With `SchemaName` set to `"dbo"`, `InitializeSchemaAsync` throws `IncompatibleEventStoreSchemaException`. The store tables are not changed. Recreate the database. A new database created with `PositionPartitioning` set to false stays supported. Row compression is on `events`, `event_tags`, and `stream_tags` unless `RowCompressionOnEvents`, `RowCompressionOnEventTags`, or `RowCompressionOnStreamTags` is false.
- `EventMetadata.Timestamp` is the time stored with the event. The in-memory, SQL Server, and Postgres stores leave it as written. They assign the commit time when the event is committed. In memory that is `CommitTimestamp` (`DateTime.UtcNow`). SQL Server and Postgres write `recorded_at`, and a read copies that column to `CommitTimestamp`. Postgres cuts `recorded_at` to whole microseconds and reuses that instant for every retry of the same append. Put the business time on the event. This is a documentation correction. Store behavior is unchanged.
- Breaking: `SqlServerEventStoreOptions.EventStoreTableName` is removed. Use `EventsTableName`. The default table name stays `events`.
- Breaking: `SqlServerEventStoreOptions.StreamRegistryTableName` is removed. Use `StreamsTableName`. The default table name stays `streams`.
- Breaking: `SqlServerEventStoreOptions.SqlSubscriptionBatchSize` is removed. Use `SubscriptionBatchSize`. The default stays 500.
- Breaking: `SqlServerEventStoreOptions.SqlSubscriptionPollInterval` is removed. Use `SubscriptionPollInterval`. The default stays 75 ms.
- Breaking (behavior in default `Tenancy.Shared` mode): `ReadByQueryAsync`, `ReadByQueryStreamAsync`, `GetMaxSequencePositionAsync`, and `Subscribe` with a query filter reject an unscoped query when `Tenancy` is `Tenancy.Shared`. Scope queries with `Query.ForTenant(...)` or explicitly read across all tenants with `Query.ForAllTenants(...)`. An unscoped `AppendCondition` is scoped to the append's metadata tenant. `DcbRepository` scopes an unscoped decision query to `ITenantContextProvider.GetTenantId()` when that id is set, and it writes `EventMetadata.TenantId` on append. `LawnDart.Projections.Lightweight` uses `Query.ForAllTenants(...)` for global projection catch-up and subscriptions.
- Breaking: every dynamic consistency boundary append writes to one fixed stream per tenant: `dcb`, or `{tenantId}:dcb` (`StreamId.Dcb(tenantId)`). The stores no longer create a `dcb:{guid}` or `{tenantId}:dcb:{guid}` stream for each append. Versions in that stream only increase: LawnDart stores use each event's global position as its version, so versions have gaps. Rely on `SequencePosition`, not on the version, for these events. `ReadStreamAsync` and `ReadStreamEnumerableAsync` on `IEventStore` and `IEventLog`, and `EventSubscriptionFilter.ForStream`, throw `ArgumentException` for that stream; read or subscribe to its events with a tag or type query. `AppendAsync(StreamId.Dcb(tenantId), events)` is a dynamic consistency boundary append with no condition, and an expected version for it throws `ArgumentException`. `DcbRepository` uses it for appends without a condition. The stream adds no stream registry entry: `GetStreamAsync` returns null for it, stream listings and counts leave it out, and `GetStreamsByTagAsync` does not return it. Events written by earlier builds under `dcb:{guid}` stream ids no longer parse and throw `FormatException` when read.
- `RequireTenantId` on `LawnDartOptions`, `InMemoryEventStoreOptions`, `PostgresEventStoreOptions`, and `SqlServerEventStoreOptions` is now `[Obsolete]` (`true` maps to `Tenancy.Shared`, `false` maps to `Tenancy.Single`).
- Postgres `append_to_stream` takes `p_condition_tenant` and does not read or write the `streams` table for a dynamic consistency boundary append. The same function is `BodyMarkerVersion` 7 and takes 40 arguments with the outbox and without it. A format 1 schema is refused. Recreate the schema before a new deployment calls this function.
- Breaking: stream ids and tags are typed. `LawnDart.EventStore.StreamId` and `LawnDart.EventStore.Tag` are small value types with no implicit conversion from or to `string`. Build a stream id with `StreamId.For(type, id)`, `StreamId.For(tenantId, type, id)`, `StreamId.Dcb(tenantId)`, or `StreamId.Parse(text)`. `StreamId.Dcb()` and `StreamId.Dcb("")` both give the plain `dcb` id, and `StreamId.Dcb(tenantId)` gives `{tenantId}:dcb`. Build a tag with `Tag.Create(key, value)` or `Tag.Parse(text)`. `ToString()` returns the canonical text, and JSON writes the canonical string. Every store applies the same rules: a tag is `key:value` with a non-empty key and value, no leading or trailing whitespace, no colon in the key, and at most 256 characters; a stream id is `{type}:{id}` or `{tenantId}:{type}:{id}` with non-empty parts, no leading or trailing whitespace, no colon in the tenant or type, and at most 255 characters. These members now take or return the typed values: `IEventStore`, `IEventLog`, and `IStreamRegistry` stream reads, appends, `GetStreamAsync`, `GetStreamsByTagAsync`, and `EnumerateStreamIdsAsync`; `IAggregateRepository` stream id overloads; `TaggedEvent`, `AppendEvent`, `RecordedEvent`, `SequencedEvent`, `QueryItem` (`ByTags`, `ByTypeAndTags`, `Tags`), `StreamMetadata`, `StreamListFilter.Tag`, and `EventSubscriptionFilter` (`StreamId`, `ForStream`). Tag providers, `ITagFormat`, `[Tag]`, `DcbEntity.Emit`, and `AggregateRoot.StreamId` stay strings and are checked when the event is saved. `OutboxMessage.StreamId` stays a string and is checked with `StreamId.Parse` when the outbox publisher publishes the message. Snapshot ids stay unchecked strings. Type `dcb` is reserved for the dynamic consistency boundary stream, so `dcb:{id}` and `{tenantId}:dcb:{id}` are rejected. `StreamIdParser` is removed; use `StreamId.Parse` or `StreamId.TryParse` and read `TenantId`, `Type`, and `Id`. With a tenant, an id may now contain colons (`acme:Order:a:b` has the id `a:b`); tenant-global and system-global projections therefore take the full remainder after the type (`a:b`) as their view key instead of stopping at the next colon. Stored tag and stream id text keeps its format. A stored stream id or tag that breaks these rules throws `FormatException` when it is read.

- Breaking: `IOutboxWriter.RecordFailureAsync` takes `long publishedTo` before the cancellation token. It defaults to 0. The writer adds those bits to the row and keeps the bits already set. A custom `IOutboxWriter` must add the parameter and store the value.
- Breaking: the outbox primary key is `global_position` on SQL Server and Postgres. `event_id` is not unique. Outbox format is 7 on both stores, stamped in `schema_info` with component `outbox`. An existing outbox table must be recreated. `IOutboxWriter.MarkAsProcessedAsync`, `RecordFailureAsync`, `MarkAsDeadLetteredAsync`, and `ResetDeadLetteredAsync` take `long sequencePosition`. There is no `Guid` overload. A repeated event id no longer throws. SQL Server outbox columns are snake_case, and `SqlServerEventStoreOptions.OutboxTableName` defaults to `outbox`. `OutboxSentRetention` defaults to 7 days. `TimeSpan.Zero` deletes a row when it is marked sent. `Timeout.InfiniteTimeSpan` keeps sent rows. Dead-lettered rows are not deleted. Processed, failed, and dead-letter times use the database clock. The SQL Server claim uses `ix_outbox_pending`. The SQL Server event store initialize and verify cover the outbox, and the writer initialize uses the setup connection.
- Default event ids are UUID version 7. When append metadata has no `EventId`, or the value is not a GUID, the in-memory, Postgres and SQL Server stores now make a version 7 id (`Guid.CreateVersion7()`) instead of a random version 4 id. `new EventMetadata()` also starts with a version 7 `EventId`. Caller ids are kept as given, including `IEvent.Id` on typed appends. Samples and docs now create event ids with `Guid.CreateVersion7()`.
- Breaking: new Postgres event store layout, schema format 7. `events` and `event_tags` are split into ranges of global position, one table per range (`events_p{n}`, `event_tags_p{n}`), instead of a list and hash split on `tenant_id`. `streams` and `stream_tags` are plain tables. The primary key on `events` is `global_position`; stream reads use a non-unique `(stream_key, version)` index, and the `streams` row still rejects a second write of the same version. `event_tags` also stores the event type, so a tag and type read stays on `event_tags`. Tag tables are created with `parallel_workers = 0`, so short tag reads do not start parallel workers. The foreign key from `events` to `event_types` is removed. `InitializeSchemaAsync` refuses an existing format 1 schema with `IncompatibleEventStoreSchemaException`; move the events into a new schema to use this layout.
- Breaking: Postgres event ids are no longer unique. The unique `(event_id, tenant_id)` index is removed and no index on `event_id` takes its place, so the same event id on two appends is two rows. The expected version on a stream append and the condition on a dynamic consistency boundary append are what stop a repeat. On Postgres an unconditional append retried after a lost reply can be saved twice; use an expected version or a condition to make retries safe. After a closed connection the store still reads the event ids back before it tries again, and returns the saved rows when it finds them. The outbox primary key is the position, so a repeated published event id is two outbox rows. The contract tests no longer carry `ContractCapabilities.AllowsDuplicateEventIds`.
- Breaking: `PostgresEventStoreOptions.PartitionCount` and `PostgresEventStoreOptions.Partitioning` are removed. Use `PositionPartitioning` and `PartitionSize`.
- Postgres `append_to_stream` takes `p_partition_limit` as its last argument. It does not open a subtransaction for each append.
- Breaking: the Postgres event store uses schema format 7. Compared with format 1, a `tenants` table maps tenant text to a whole-number `tenant_key`. Key 0 is the reserved `default` tenant. Events, streams, stream tags, and snapshots use `stream_key` and `tenant_key`. Events no longer store stream id text. `append_to_stream` takes `p_tenant_key` after `p_tenant_id` and writes `stream_tags` itself. An existing streams row is locked with `SELECT FOR UPDATE` and written once at the end of the append. The `streams_sync_tags` trigger, the stream-tag copy on setup, the `tags` column on `streams`, and the `ix_streams_last_position` index are removed. `stream_tags` has an index `ix_stream_tags_stream` on `(stream_key, tag_id)` so a stream tag read does not scan the table. `GetStreamsUpdatedAfterAsync` reads from events by position. `PostgresEventStoreOptions.EnableStreamRegistry` is removed. `InitializeSchemaAsync` refuses a format 1 schema with `IncompatibleEventStoreSchemaException`. A tenant key the store has cached is checked against the `tenants` table on every append, and the cache is filled only after a committed append. A snapshot saved before the first append adds a streams row with version -1 and no events, the same as SQL Server. Move existing events into a new schema to use this layout.
- Breaking: Postgres event store tag tables use schema format 7. Compared with format 1, a `tags` table stores each tag text once per tenant with a whole-number `tag_id`; the same tag in two tenants has two ids. `event_tags` stores `tag_id`, `global_position`, and `event_type_id`, with the primary key `(tag_id, global_position)` and the event type as an included column, plus the index `ix_event_tags_type` on `(tag_id, event_type_id, global_position)`. `stream_tags` stores `tag_id` and `stream_key`, with the primary key on both and the index `ix_stream_tags_stream` on `(stream_key, tag_id)`. `events.tags` still holds the tag text. `append_to_stream` is `BodyMarkerVersion` 7 and takes 40 arguments; it adds `p_tag_ids`, `p_stream_tag_ids`, and `p_tag_ids_cond`, adds a tag a tenant has not used before to `tags`, and returns the tag ids it wrote as a fourth column. A tag id passed in is used only when its `tags` row has the same tenant and the same text. Locks are still taken on the tag text. Tag reads and conditions look up tag ids first; a query whose items all name tags with no id returns nothing without reading `event_tags`. The store keeps up to 100,000 tag ids in memory and adds an id only after a read finds it or an append that wrote it commits. A read across tenants keeps every tenant's ids for up to 10,000 tag texts and counts the `tags` rows for its texts in the same statement; when another tenant added the tag since, it looks the texts up again and reads again. A format 1 store from 0.7.0-alpha.8 stores tag text on the tag rows. `InitializeSchemaAsync` throws `IncompatibleEventStoreSchemaException`. Recreate the database to use this layout. The in-memory store is unchanged.
- Postgres stream reads and tag reads use a prepared statement on a direct or session-pooled app connection. They are not prepared when the app connection looks like a transaction pooler. `PostgresEventStoreOptions.PrepareReadCommands` overrides that: leave it unset (the default) to use the connection string, set `true` to always prepare, and set `false` to never prepare.
- When one metadata `EventId` is copied onto several events in one append, the first event keeps it and each repeat gets an id that keeps the version, the variant and, for version 7, the time of the original. Only the last four bytes change. The same metadata gives the same ids on every attempt. Earlier versions changed the first bytes instead, so a repeat made by an earlier version gets a different id now.
- Breaking: new SQL Server event store layout, schema format 7. Names are lower case: `events`, `event_tags`, `event_types`, `tags`, `streams`, `stream_tags`, `tenants`, `schema_info`, `append_fence`, and the sequences `event_position` and `stream_key_sequence`. Columns follow the Postgres names (`global_position`, `stream_key`, `tenant_key`, `recorded_at`, `payload`, `event_type_id`). `streams` is keyed by (`tenant_key`, `stream_id`) and clustered on `stream_key`. Dynamic consistency boundary events use `stream_key` 0 and have no `streams` row. A stream load is one statement. The append writes the stream tag rows, so the `StreamTags` trigger and the tag backfill are gone. The format stamp is a row in `schema_info`. Metadata and snapshot state are `VARBINARY(MAX)` holding UTF-8. Initialize refuses a schema by structure: another format, including format 6 from 0.7.0-alpha.8, a format 7 stamp whose tables do not match this layout, and store tables with no stamp. It throws `IncompatibleEventStoreSchemaException`. The store tables are not changed. Drop and recreate; no rows are copied. Back up first.
- Breaking: the SQL Server event store default schema is `lawndart` for the default context and the context name for any other context. Earlier releases used `dbo`. Set `SchemaName = "dbo"` to keep a store there. When `SchemaName` is not set, the new schema has no store, and `dbo` holds one, initialize creates that schema when it is missing, then throws `InvalidOperationException` before the format check. The empty schema can remain. The store tables are not changed. `SqlServerInboxStoreOptions.SchemaName` follows the same rule.
- Breaking: `UseSqlServer` and `UsePostgres` throw at registration when two contexts resolve to the same schema.
- Breaking: SQL Server event ids are no longer unique. The unique `(TenantId, EventId)` index is removed, so the same event id on two appends is two rows, as on Postgres. `EventAlreadyAppendedException` is removed from `LawnDart`. The outbox primary key is the position, so a repeated event id is two outbox rows as well. The in-memory store does not reject a repeated event id, and the contract flags `AllowsDuplicateEventIds` and `EnforcesEventIdAcrossTenants` are removed.
- Breaking: `SqlServerEventStoreOptions.EnableStreamRegistry` and `AutoMaintainRegistry` are removed. The stream registry is always on.
- Breaking: stream ids are case sensitive on SQL Server. `streams.stream_id` has a binary collation, so `acme:Order:1` and `acme:order:1` are two streams, and prefix filters match case. Earlier releases followed the database collation, which is case-insensitive by default. Existing data that relies on two spellings of one stream will not match.
- Breaking: tenant ids are case sensitive on SQL Server. `tenants.tenant_id` has a binary collation, so `Acme` and `acme` are two tenants.
- SQL Server event store indexes: added `ix_events_type` on (`event_type_id`, `global_position`) and, with `Tenancy.Shared`, `ix_events_tenant` on (`tenant_key`, `global_position`). Removed `IX_Events_Timestamp`, `IX_LastSequencePosition` and `IX_LastEventAt`. `GetStreamsUpdatedAfterAsync` reads the events table.
- Breaking: SQL Server `tags` stores each text once per tenant with a bigint `tag_id`. The same text in two tenants has two ids. A format 6 store from 0.7.0-alpha.8 stored each tag text once for the database, with an `INT` id. `event_tags` and `stream_tags` store the per-tenant id. `ix_event_tags_type` is on (`tag_id`, `event_type_id`, `global_position`). `InitializeSchemaAsync` throws `IncompatibleEventStoreSchemaException` for that format 6 store. Recreate the database.
- An across-tenant SQL Server tag read seeks each tenant's tag id on (`tag_id`, `global_position`).
- Breaking: the SQL Server `events_readable` view replaces `{table}_Readable`. The earlier columns `EventJson`, `EventType`, `EventTypeId`, `SchemaVersion`, and `CodecId` are `event_json`, `event_type`, `event_type_id`, `schema_version`, and `codec_id`.
- A SQL Server projection runner that catches `ProjectionLeadershipLostException` drops that term and tries to lead again after `LeadershipRetryDelay` (default 1 second, doubling up to `LeadershipRetryMaxDelay`, default 30 seconds). The checkpoint save rolls back.
- A dynamic consistency boundary event's version only increases. It is not a count and it has gaps. The stores currently set that version to the event's global position. An earlier note that a Postgres dynamic consistency boundary stream starts at version 0 was wrong.
- SQL Server 2019 is the stated minimum. CI runs the SQL Server tests on it and on the current release. `LAWNDART_MSSQL_IMAGE` points the tests at another image.
- `ContractSkip.Unless` throws `ArgumentException` when the reason is blank, so a custom backend author sees it. The contract testing page lists the tests each store skips and the reason.
- Breaking: `AppendOutcomeUnknownException` moved from the `LawnDart.EventSourcing.Postgres` package (`LawnDart.EventSourcing.Postgres.EventStore`) to the `LawnDart` package (`LawnDart.EventStore`). The message is "The append was sent and the store could not tell whether it was saved. Read the stream, or run the append condition's query, before sending it again."
- After a SQL Server commit is attempted, the store does not send the append again. A read of the reserved positions returns the landed append, throws the original error when the rows are absent, or throws `AppendOutcomeUnknownException` when the read cannot tell. The read uses `READCOMMITTEDLOCK` and ignores a cancellation that arrived during the commit. When the rows are absent the original error is rethrown, and that error can be `OperationCanceledException`. When the read cannot tell, the call throws `AppendOutcomeUnknownException`. A cancellation before the commit is attempted still throws `OperationCanceledException`. A cancelled call waits for the read. The wait stops at the connection timeout, at `LOCK_TIMEOUT` 30000, or at `CommandTimeout` 60. A transient error before the commit is attempted is retried. A transient error after the commit was attempted is not.

### Added

- `LawnDart.Cli` is a .NET tool, command `lawndart`. `lawndart kit init` copies the build kit into an application repository for Claude, Cursor, Copilot, or `AGENTS.md`. `lawndart kit update` rewrites the files the tool owns and leaves a file you edited unless you pass `--force`. A file that left the kit is removed when it still matches. An edited file that left the kit stays, and each update reports it until you delete it or pass `--force`. A link that is not in the installed kit points at the git tag for that tool version, or at `main` when the version is a height build.
- A format 7 store can change position ranges, range size, or, on SQL Server, row compression and keep its events. Copy the rows into a new schema, or rebuild the SQL Server indexes in place and update the `schema_info` stamp. `InitializeSchemaAsync` does not switch the layout. The steps are in `docs/POSITION_RANGES.md`. Postgres cannot change a table between partitioned and plain in place, so it uses the copy.
- `SqlServerEventStoreOptions.PositionPartitioning` (null means on; `Tenancy.Isolated` is refused at startup in this release) and `SqlServerEventStoreOptions.PartitionSize` (default `SqlServerEventStoreOptions.DefaultPartitionSize`, 100,000,000 positions; allowed from 10,000 to 10^15). Both are stamped in `schema_info` (`partitioning`, `partition_size`). `SqlServerEventStoreOptions.MigrationConnectionString` is the setup connection. When it is null, `ConnectionString` creates the schema. `RowCompressionOnEvents`, `RowCompressionOnEventTags`, and `RowCompressionOnStreamTags` default to true.
- `SqlServerEventStore.EnsurePartitionsAsync` creates the position ranges up to the newest position plus two empty ranges ahead. `InitializeSchemaAsync` runs it, and appends start it in the background as the newest position nears the last range. The background check splits only empty ranges. It stops at the first boundary that already has rows, and it does not split later empty boundaries past that one. `InitializeSchemaAsync` does not report a hole and does not repair one. `EnsurePartitionsAsync` is the repair: it creates every missing boundary from the first range through the two empty ranges ahead, including a gap in the middle and a range that already holds rows. That takes a schema lock and moves those rows, so run it when the database is quiet. The work runs in `ensure_event_partitions`, which runs as the procedure owner. The app login needs `EXECUTE` on it. Setup grants that to `PUBLIC`. `VerifySchemaAsync` checks the function and the scheme, and a missing function or scheme is reported as itself. A split waits 200 milliseconds for its lock, then backs off. When the background work fails, the store logs one warning and pauses it for 30 seconds. It also logs one warning when the newest position enters the last range. `VerifySchemaAsync` checks the stamp, the function, the scheme, aligned indexes, the procedure marker, and row compression. It reports missing ranges through the one that holds the newest position, and it reports when those newest rows still sit in the last range. When many ranges are missing it names the first ones and how many more. It does not pass while a range is missing. An append does not fail when a range is missing: `RANGE RIGHT` stores that row in the last range.
- `LawnDart.Tenancy` (`Single`, `Shared`, `Isolated`) and `SingleTenantId` on `LawnDartOptions`, `InMemoryEventStoreOptions`, `PostgresEventStoreOptions`, and `SqlServerEventStoreOptions`. `UseInMemory`, `UsePostgres`, and `UseSqlServer` copy `Tenancy`, `SingleTenantId`, and `ValidateNames` from `LawnDartOptions` before the store callback runs. `Tenancy.Shared` is the default and matches the previous `RequireTenantId = true` requirement on writes. `Tenancy.Single` allows `{type}:{id}` streams when `SingleTenantId` is null, or `{tenant}:{type}:{id}` streams matching `SingleTenantId` when set. `Tenancy.Isolated` is refused at startup with `NotSupportedException`.
- `Query.TenantId`, `Query.AllTenants`, `Query.ForTenant(string tenantId)`, and `Query.ForAllTenants(...)` for scoping event-log queries, max-position reads, subscriptions, and dynamic consistency boundary append conditions. `DcbSnapshotId.FromQuery` includes `TenantId` and `AllTenants` in the canonical snapshot hash.
- `LawnDart.EventSourcing.Testing` ships `EventIdContractTests`. It checks that a missing event id is stored as a new UUID version 7, that a caller id is kept, and that one id copied onto every event of an append gives distinct ids. A store opts in through the new optional `ContractEventStore.ReadStoredEventIdsAsync`, which returns the stored event ids in position order. The in-memory, SQL Server, and Postgres stores run it.
- `PostgresEventStoreOptions.PositionPartitioning` (null means on; `Tenancy.Isolated` is refused at startup in this release) and `PostgresEventStoreOptions.PartitionSize` (default `PostgresEventStoreOptions.DefaultPartitionSize`, 100,000,000 positions; allowed from 10,000 to 10^15). Both are stamped in `schema_info` (`partitioning`, `partition_size`), and a later open with other values is refused.
- `PostgresEventStore.EnsurePartitionsAsync` creates the position ranges up to the newest position plus two empty ranges ahead. The store also does this by itself: `InitializeSchemaAsync` runs it, appends start it in the background as the newest position nears the last range, and an append that reaches past the last known range adds the range inside its own transaction. The work runs in the new `ensure_event_partitions` function, which runs as the schema owner and is safe to call from many nodes at once. `VerifySchemaAsync` checks the stamp, the function, and that the range holding the newest position exists and is attached. The function is granted to `PUBLIC` and needs `USAGE` on the schema; a role set up by hand needs no extra grant for it (see `POSITION_RANGES.md` for the grants an app role needs). It also works inside a repeatable read or serializable transaction. When the background work fails, the store logs one warning and pauses it for 30 seconds. It also pauses for 30 seconds when a run makes no progress, as when the newest position the store saw is above the sequence after a restore. An append whose insert misses a range another append attached a moment earlier is tried again in a new transaction.
- `OutboxMessage.PublishedTo` records which publishers already published a row, one bit per publisher in registration order.
- `EventSourcingOptions.OutboxSentRetention` (default 7 days) and `IOutboxWriter.DeleteSentAsync`. The outbox processor deletes sent rows on its own loop. `OutboxTelemetry` counts `outbox.deleted`.
- SQL Server tables, columns, indexes, sequences, and the format stamp are listed in `docs/SQL_SERVER_TABLES.md`.
- Tenancy modes, query scope, and how a host maps a caller onto `Query.ForTenant` or `Query.ForAllTenants` are in `docs/TENANCY.md`.
- SQL Server projections register `SqlProjectionStoreOptions` (`EnableSingleRunnerLock`, `LockProbeInterval` default 2 seconds) and `SqlProjectionRunnerLock`.
- `ContractCapabilities.CanFailAppendReadBack` and `IContractHooks.FailNextReadBack` let a contract test fail the read that follows a commit. The caller then sees `AppendOutcomeUnknownException`.

### Fixed

- Keeping pending rows on Postgres deletes the outbox stamp and renames the old pending index and primary key before initialize. The steps are on the outbox page.
- `TimeSpan.Zero` sent retention does not delete a dead-lettered row when that row is marked processed.
- The Postgres event store no longer scans from position zero on its first read after startup when establishing the read horizon; it starts from the highest committed position once active transactions on the initial snapshot finish, keeping the same uncommitted-event guarantees.
- `InMemoryOutboxWriter.GetUnprocessedAsync` and `GetDeadLetteredAsync` now return copies of stored `OutboxMessage` rows instead of live references, so `OutboxProcessor` counts attempts the same way as SQL Server and Postgres and dead-letters after the configured attempt limit.
- A hand-registered `MessageSubscription` without an `AddReactor` or `AddEventProcessor` subscriber no longer skips the startup listener check. The check probes the transport and warns or throws as configured.
- With more than one `IOutboxPublisher`, a failed publisher no longer sends the row again through the publishers that already published it. The processor calls each registered publisher in order and records the ones that succeeded on the row when another one fails. The next attempt calls only the rest. Attempt counting and the attempt limit are unchanged. A context supports up to 64 publishers. Startup throws when more are registered. Keep the registered publishers, and their order, the same while rows wait to be published.
- A failed outbox processor loop now follows `HostOptions.BackgroundServiceExceptionBehavior`, the same as any other background service. The default, `StopHost`, stops the host. Before, the failure was logged and the host kept running without publishing. Shutdown is not treated as a failure.

### Known limits

- The Postgres inbox table keeps schema format 1. `PurgeExpiredAsync` deletes every row whose `processed_at` is before the cutoff, in one statement. It does not delete in batches of 1000. The Postgres inbox gets a new layout in a later release, and Postgres users recreate the table then.
- Postgres projection tables are unchanged from 0.7.0-alpha.8. They have no schema format stamp.

## [0.7.0-alpha.8] - 2026-11-15

### Changed

- Breaking: `RabbitMqTransportOptions.UnroutablePublish` and `AwsSqsTransportOptions.UnroutablePublish` default to `Throw`. A publish with no queue throws. The outbox keeps the row and tries it again until the attempt limit. Set the option to `Warn` to log and return. `Warn` marks the outbox row processed.
- Breaking: Every publish on the in-process transport throws when that message type has no subscriber. A direct call does this too. The caller still has the message. The outbox keeps the row and tries it again. Attempt counting and the max-attempts limit are unchanged.
- Amazon SQS remembers a topic that has a queue for the life of the process and does not ask again for that topic. A later removal of the last queue is noticed when the process starts again. Until then, a publish is accepted and the outbox marks the row processed.
- Breaking: SQL Server events are schema format 6. Each tag text is stored once, with a whole-number id. An event tag row stores that id, the global position, and the event type id. A stream tag row stores the tag id and the stream key. A dynamic consistency boundary query reads those tag rows. An append condition does the same. The events table is read to return the matching events. `Events_Readable` still shows the tag text. An events table with an older stamp, including format 5, is left as it is. Drop those tables and create them again.
- SQL Server appends now send one batch per append. The batch takes the append locks, checks the condition or the expected version, reserves one position range for the events in that append, and inserts those events. Commit is a separate call. Versions, conflicts, per-event tags, outbox rows, and subscription wake-up are unchanged.
- Breaking: SQL Server events are schema format 5. The events table is clustered on global position. Each event stores a numeric stream key and a tenant id. The stream id text lives on the stream registry, which is always maintained. Event ids are unique for one tenant. Stream snapshots use the stream key. `Events_Readable` still shows the stream id text. An append of a stream waits while another append of that same stream is open. When both name the same expected version, the one that waits throws `ConcurrencyException` after the first commits. An events table with an older stamp is left as it is. Drop those tables and create them again.

### Added

- The outbox processor waits until the host has started every hosted service before it publishes. On shutdown it stops taking new rows before listeners unsubscribe, finishes the row already in flight, and leaves later rows unprocessed. That wait uses the host shutdown timeout. When the timeout fires, the processor logs a warning and shutdown continues. If the processor never started, shutdown does not wait and does not log that warning.
- Startup checks published event types for a listener on the in-process transport and on Amazon SQS. A type registered with `AddReactor` or `AddEventProcessor` counts as a listener, and the check does not ask the transport about that type. RabbitMQ and Azure Service Bus do not report listeners at startup. The host logs that and continues. When startup is set to stop on a missing listener, that log is a warning. Amazon SQS lists topics and subscriptions for a published type this process does not subscribe to, which needs permission to list them. When that list fails, the host logs that and continues. `MessageTransportOptions.OnMissingListenerAtStartup` defaults to `Warn`, which logs one warning per type the check finds with no listener. `Throw` stops host startup only when the check finds a type with no listener. The outbox polls every 5 seconds by default, allows 10 attempts, and has no extra delay between attempts. A new append can wake it sooner. A row with no listener is marked `DeadLetteredAt` after about 10 polls, roughly 50 seconds with those defaults. `ResetDeadLetteredAsync` or `ResetAllDeadLetteredAsync` clears that mark, sets `Attempts` to 0, and the processor publishes the row again on its next poll.
- Messaging packages share internal types with LawnDart for the listener check. Install those packages from the same release.

### Fixed

- A reactor skips a message only when that message was already processed. When another attempt still holds the claim, handling throws. That failure is logged at debug and counted on `reactor.errors`. On the in-process transport the throw fails the publish, so the outbox keeps the row. The next poll tries again and counts an attempt while the claim is still held. The claim lease defaults to 30 seconds, and the outbox attempt limit can be reached first. On a broker the publish has already completed, so the outbox row is marked processed. The broker tries that delivery again. With `DeadLetterFailedMessages` left false, the last failure is thrown and the message is not parked. With the flag true, the transport retry budget can park the message. That budget defaults to 5 attempts and a 5 second delay, which can finish before the 30 second claim lease ends.
- The reactor host handles each message in a new dependency injection scope and disposes that scope when handling finishes.
- A SQL Server append writes each new stream tag from the id it already holds. A condition tag that is not registered matches no event.
- A subscription reads again when a wake-up names a position that an open transaction still hides. The wake-up is consumed by the read that misses the row, and the transaction that clears the head does not signal. Postgres and SQL Server both retry that read. The idle poll is unchanged.
- Library awaits, including the Postgres event store and the command endpoint registrar, no longer capture the caller's synchronization context.

## [0.7.0-alpha.7] - 2026-11-13

This release publishes an outbox row only for an event the context declares. That is a breaking change. [Moving to declared events](docs/OUTBOX_PATTERN.md#moving-to-declared-events) shows how to move.

0.7.0-alpha.6 has the same code and was tagged before these notes were added.

### Breaking

- With the outbox on, an append writes an outbox row only for an event the context declares with `PublishEvents`. An undeclared event is stored and gets no row. In-memory, SQL Server, and Postgres follow this rule on a stream append and on a dynamic consistency boundary append. There is no setting that publishes every event. The host fails when the store is resolved if the outbox is on and nothing is declared. The message names the context and lists its event types.
- A raw `IEventLog` append writes an outbox row only when the caller sets `AppendEvent.Outbound`. The store does not translate that append.
- The outbox row is the declared integration event, with reduced metadata. It keeps the source event id (this is the message id), tenant, correlation, causation, trace id, span id, the source event's business time, and the notice's event name and schema version. `Custom` holds only `lawndart.source-event-id` and `lawndart.source-event-type`. User, network, account, and authorization fields are not copied. A notice that needs a user id carries it on the event.
- The outbox row id is the source event id. `MessageTransportOutboxPublisher` uses that id as the message id and adds the header `outbox.sourceEventId`.
- `PublishedEventCatalog` fails when two contexts publish one event name with different .NET types.
- The six-argument `AppendEvent` constructor was removed. A program already compiled against that constructor must be rebuilt. Source that calls `AppendEvent` still compiles. The constructor takes an optional `OutboundEvent` at the end.

### Added

- `PublishEvents` on the bounded context builder declares what leaves the context. `Publish<T>()` sends an event that already lives in a contracts project as stored. `Translate<TInternal, TPublic>(...)` is the normal case: it turns one internal event into one integration event, and returns null to publish nothing for that event. `WithUpcasters<TMarker>()` inside `PublishEvents` reads an outbox row written with an older version of a published event. `AddTranslator<T>()` and `AddTranslators<TMarker>()` register those translations as classes.
- `PublishedEventMap.NothingDeclaredMessage` is public. A store throws `InvalidOperationException` with that text when the outbox is on and the context declares nothing. The text names the context and lists its event types.
- `LawnDart.EventSourcing.Testing` ships `OutboxPublicationContractTests` (11 tests) and `ContractOutboxMaps`. An outside store calls `ContractOutboxMaps.For` to build the published-event map. With the outbox on and nothing declared, that call throws `PublishedEventMap.NothingDeclaredMessage`. The in-memory, SQL Server, and Postgres stores run the same 11 tests.
- `UseInMemory` takes `EnableOutbox`. When it is true, the in-memory store records a message for each declared event, and the outbox processor publishes those messages.

### Changed

- `EnableOutbox` lives on `EventSourcingOptions`. `SqlServerEventStoreOptions` and `PostgresEventStoreOptions` inherit it, so existing `o.EnableOutbox = true` on those options still compiles.
- `AddMessageTransportOutboxPublisher()` with no event types reads `PublishedEventCatalog`, the union of every context's published types. Pass types when that catalog is not registered. Resolution fails when neither is present.

## [0.7.0-alpha.5] - 2026-11-09

This release loads a Dynamic Consistency Boundary decision with a query. `GetOrCreateEntityAsync` and `CreateEntityAsync` take that query, and the same query guards the append. The Library borrow loads the book and the member's loans. Docs show the Academy decision query, and Academy enrollment sees another student's seat, so one remaining seat cannot be taken twice. The build kit targets LawnDart 0.7.

### Changed

- **Breaking:** A Dynamic Consistency Boundary decision takes a query: one or more items, OR across items, tags AND and event types OR inside an item. `GetStateAsync`, `GetStateAtAsync`, `GetLastSequencePositionAsync`, `CreateEntityAsync`, and `GetOrCreateEntityAsync` take that `Query`. The same query loads the entity and guards the append. `DcbEntity.DecisionQuery` holds it. `ConsistencyTags` and `DcbSnapshotId.FromLoadTags` are removed. Each new event is still stored with only its own tags. `DcbSpec.For` takes the query. The snapshot key is the hash of the query. A query with no items, an empty item, or a partition filter is rejected. Each event a decision emits should match at least one item of its query.
- The Library sample borrow loads `BookLoan.ForLoan`: the book tag, or `book-borrowed` and `book-returned` with the member tag. Add book loads `BookLoan.ForBook`. `BookAdded` is stored with the book tag only, so a borrow sees that book and the member's loans of other books.

### Fixed

- The tagging guide, the concepts page, the stream ID page, and the domain-model and host-setup skills load a Dynamic Consistency Boundary entity with a decision query. The Academy example is `EnrollmentDecision`: the section tag, or `StudentRegistered`, `StudentEnrolled`, `RegistrationConfirmationSent`, and `RegistrationCancelled` with the student tag. `StudentRegistered` is stored with the student tag. `SectionCreated` is stored with the section and course tags.
- The Academy demo enrollment loads `EnrollmentEntity.EnrollmentDecision`: the section tag, or `StudentRegistered`, `StudentEnrolled`, `RegistrationConfirmationSent`, and `RegistrationCancelled` with the student tag. Another student's seat reservation is visible, so one remaining seat cannot be taken twice. `StudentRegistered` is stored with the student tag. `SectionCreated` is stored with the section and course tags.

## [0.7.0-alpha.4] - 2026-11-04

This release writes each event with only its own tags on every store, and both `IEventStore` appends now take each event with its own tags. On SQL Server, when appends with an append condition conflict, exactly one gets through. The event store contract suite ships as the new `LawnDart.EventSourcing.Testing` package. The build kit targets LawnDart 0.7.

### Added

- `LawnDart.EventSourcing.Testing` ships LawnDart's event store contract suite as abstract xUnit tests. Any `IEventStore` and `IEventLog` implementation can run it by implementing `IContractBackend`, which opens a fresh store for each test. It covers stream and log appends and reads, each event's own tags, repeated tags, Dynamic Consistency Boundary appends and races, the stream registry, and live subscriptions when the store has them. The in-memory, SQL Server and Postgres stores run the same suite. The package uses only public LawnDart API. See [EventSourcing.Testing](docs/packages/eventsourcing-testing.md).

### Fixed

- SQL Server: concurrent appends with an append condition now let exactly one through when they conflict. Before, more than one could succeed when a condition had an item with event types and no tags, mixed such an item with tagged items, or matched by type and tag while other events with that tag sat after the `after` position. Every SQL Server append, plain stream appends included, now takes named SQL Server locks (`sp_getapplock`) held until commit: one store lock, shared, plus a shared lock on each tag it writes. An append with a condition takes an exclusive lock on each condition tag, and takes the store lock exclusive when any condition item has no tags. Such a condition waits for every append in progress and holds up new appends until it finishes, as on Postgres. An append with more distinct tags than the new `SqlServerEventStoreOptions.AppendLockTagThreshold` (default 64) takes the store lock exclusive instead of one lock per tag.
- SQL Server: an append condition looks up its event type names again after taking its locks, so an event whose type was stored for the first time just before the check is no longer missed.
- The `AppendCondition.After` documentation now says that events at or before the position are ignored.
- A Dynamic Consistency Boundary entity writes each emitted event with only that event's tags: the tags passed to `Emit` for it and the tag provider's tags for it. Before, every event in the command got the load tags, the tags of every replayed event, and the tags of the other events in the command. A query for one student then returned events about the course only, and an unrelated decision could fail with a conflict. The append condition is unchanged. It is still built from the load tags.
- `AggregateRepository.SaveAsync` writes each event with its own tags. Before, every event in a save got the tags of all events in that save.
- `DcbEntity.Tags` no longer collects tags from replayed events.
- A tag repeated on one event is written once, on every store. The first copy of each tag stays, in the order given. Tags compare exactly, so `Course:1` and `course:1` are two tags and spaces are not trimmed. Before, a repeated tag stopped the append on SQL Server with a primary key error, stopped it on Postgres with a `ConcurrencyException` that read like a version clash, and was kept twice by the in-memory store. A query item that names a tag twice still matches the same events as naming it once.

### Changed

- **Breaking:** `IEventStore.AppendAsync` takes each event with its own tags. Both appends now take `IEnumerable<TaggedEvent>`, and the `tags` parameter is gone. A `TaggedEvent` is one event plus the tags written on that event only, for example `new TaggedEvent(orderPlaced, "order:42", "customer:7")`. There is no tag list for the whole call anymore, so one event's tags never land on another event. One call is still one atomic write under one expected version or one append condition. Metadata is still one value per call. A repeated tag on one `TaggedEvent` is kept once, with the same rule as `AppendEvent`. The in-memory, SQL Server, and Postgres stores write exactly the tags each `TaggedEvent` carries.
- **Breaking:** `IDcbRepository.AppendWithContextAsync` takes `IEnumerable<TaggedEvent>` in place of an event list and one tag list. Each event is written with its own tags, the tag provider's tags for that event, and the tenant tag when tenant isolation is on. The tenant tag is added to each event that has no `tenant:` tag of its own.
- Calls with no tags keep compiling. `EventStoreAppendExtensions` in `LawnDart.EventStore` adds `AppendAsync(streamId, events, ...)` and `AppendAsync(events, condition, ...)` for plain events. They wrap each event in a `TaggedEvent` with no tags. Add `using LawnDart.EventStore;` if a file calls a store class directly and does not have it.
- To update a call that passed `tags:`, wrap each event in a `TaggedEvent` with the tags that belong to that event and drop the `tags:` argument. A class that implements `IEventStore` changes its two `AppendAsync` methods to the new signatures. `IEventLog` does not change.

## [0.7.0-alpha.3] - 2026-10-26

This release adds a read-only schema check, Postgres hosting notes, and a Library sample on Postgres. The build kit targets LawnDart 0.7.

### Added

- A hosting guide covers a direct Postgres connection and PgBouncer. It names which connection string is the app connection, which is the listener, and which is schema setup, and it explains the pooler warning. Facts are dated and linked to the Postgres and PgBouncer docs.
- Partition and tenant notes cover the hash buckets and the tenant key.
- A backend differences page records the contract flags. On Postgres an event id is unique per tenant unless the outbox is on. Stream ids match exactly, including case. The in-memory store and SQL Server reject that same event id on a second tenant. SQL Server stream ids follow the database collation.
- The Library host can run on Postgres. `AddPostgresLibrary` registers the host. `InitializePostgresLibraryAsync` creates the tables from a separate command. A compose file starts Postgres for that sample.
- `VerifySchemaAsync` reads the format stamp and the required tables, functions, triggers, partitions, and key indexes. It returns `SchemaCheckResult` and does not create or change objects. Call it at startup. `ThrowIfMismatch` throws `SchemaMismatchException` when the schema does not match. The Postgres check compares the whole body of `append_to_stream` and `save_projection_flush`. The schema has that one function, and the marker version must be the exact number this version writes. An extra overload does not match. A custom `IOutboxWriter` returns a match until it overrides `VerifySchemaAsync`. `InMemoryOutboxWriter.VerifySchemaAsync` returns a match. See [Schema initialization](docs/SCHEMA_INITIALIZATION.md).

### Fixed

- A Postgres or SQL Server read that names several event types returns the events whose names are already stored when another requested name is not in the event name table yet. Postgres `InitializeSchemaAsync` records each catalog event name. Running it again leaves one row per name and does not assign that name a new id. A name that is still absent matches no rows. Events up to the last one returned are delivered. The position does not move past them to the current end until every requested name is stored.
- A Postgres subscription tries again when the connection closes while it is opening. That happens when the database is restarting.

### Changed

- Schema setup runs once per deploy from a deploy job, a migration step, or an admin tool. Normal app startup does not run it. An older copy that restarts can run its own schema setup at startup and change a schema a newer copy already upgraded. That copy can put an older append function back, or append events with no outbox rows. Upgrade the schema with the new version, make sure no older copy can start, then turn on `EnableOutbox`. See [Schema initialization](docs/SCHEMA_INITIALIZATION.md).

## [0.7.0-alpha.2] - 2026-10-22

This release adds the Postgres outbox and the `LawnDart.Messaging.Postgres` inbox. The build kit targets LawnDart 0.7.

Deploy with `EnableOutbox` false until no 0.7.0-alpha.1 copy can run. If your host keeps older versions of the app running, stop them first. Then set `EnableOutbox` to true. On a brand-new database, initialize the event store with this version first. The 0.7.0-alpha.1 event store cannot initialize a schema that this inbox created first.

`InitializeSchemaAsync` on a database created by 0.7.0-alpha.1 adds the `outbox` table when it is missing. The events format stays at 1. A process still running 0.7.0-alpha.1 calls the original append function and can keep appending. That process does not write outbox rows, and the store does not report that. An inbox or outbox table created first in a schema does not block `InitializeSchemaAsync` for the event store.

### Added

- Postgres `EnableOutbox` writes one outbox row per appended event in the same statement as the append. `GetUnprocessedAsync` claims rows in position order and sets `claimed_until` to the current time plus `OutboxClaimLease` (default 30 seconds). A claim that has expired can be claimed again. `TimeSpan.Zero` lets the next poll claim the row. Marking a row processed, or recording a failure, clears the claim. A dead-lettered row stays out of the claim until reset. Reset clears the dead-letter time and sets attempts to 0.
- With the Postgres outbox on, the same event id on two tenants throws `EventAlreadyAppendedException`. The outbox row id is the event id, so it is unique in the schema. With the outbox off, event ids stay unique per tenant.
- `LawnDart.Messaging.Postgres` stores inbox deduplication. `AddPostgresInboxStore` and `InitializePostgresInboxStoreAsync` follow the same registration as `AddSqlInboxStore`. `TryClaimAsync` is one statement. The default schema is `lawndart`. The `public` schema is rejected. The inbox key is at most 256 characters.

## [0.7.0-alpha.1] - 2026-10-22

This release adds the Postgres event store and paged stream listing. The build kit targets LawnDart 0.7.

Upgrade SQL Server by calling `InitializeSchemaAsync` once before listing. It adds the `StreamIdBin` column, which rewrites the `Streams` table, so run it when other writers can wait. The events stamp stays at format 4, and an older build can keep writing during a rolling deploy.

### Breaking

- An in-memory append checks the tenant id. `InMemoryEventStoreOptions.RequireTenantId` defaults to true. `UseInMemory` copies `LawnDartOptions.RequireTenantId` and `ValidateNames` onto the store. A hosted in-memory app, and a store constructed with `new InMemoryEventStore()`, rejects a stream id with no tenant prefix and a dynamic consistency boundary append with no `TenantId`. An append whose stream id and event metadata name two different tenant ids throws. That check also runs when `RequireTenantId` is false. An empty tenant id is still rejected. To upgrade, add a tenant prefix and `TenantId`, or set `RequireTenantId` to false.
- `default` in any casing is a reserved tenant id. A caller-supplied tenant id of `default`, `Default`, or `DEFAULT` is rejected. When `RequireTenantId` is true and no tenant id is given, the save throws. To upgrade, set `LawnDartOptions.ValidateNames` to false before `AddBoundedContext` to keep an existing tenant id of `default`.
- SQL Server view and checkpoint stores are in the package `LawnDart.Projections.Lightweight.SqlServer`. `SqlViewStore`, `SqlCheckpointStore`, `AddSqlProjectionStores`, and `InitializeSqlProjectionStoresAsync` are in the namespace `LawnDart.Projections.Lightweight.SqlServer`. `LawnDart.Projections.Lightweight` no longer depends on `Microsoft.Data.SqlClient`. To upgrade, add that package and `using LawnDart.Projections.Lightweight.SqlServer`.
- `LightweightProjectionRunnerService`'s constructor takes an optional `IProjectionRunnerLock`. To upgrade, rebuild a program already compiled against the previous constructor. Source that calls the old constructor still compiles.

### Added

#### Postgres event store

- `LawnDart.EventSourcing.Postgres` stores events in Postgres 15 or newer. `UsePostgres(...)` follows the same bounded-context registration as `UseSqlServer(...)`. The `default` context uses schema `lawndart`. Any other context uses its own name as the schema. Tables do not go in `public`. Events, streams, and tags are partitioned by tenant into 8 hash buckets (1 to 64, chosen when the schema is created). A stream with no tenant prefix is stored under the tenant key `default` when `RequireTenantId` is false. Event ids are unique per tenant. Stream ids match exactly, including case. JSON payloads are stored as jsonb. A JSON payload that contains a null character is stored as bytes. Call `InitializeSchemaAsync` before the first append.
- A closed connection is tried once when the store can tell the append was not saved. That includes the first append after a restart. The store drops that connection and logs one warning. When Postgres is still starting, that try waits first. When the store cannot tell, it reads the event ids on that stream. If every event is stored there under the same event name, the call returns them. If the read still cannot tell, the call throws `AppendOutcomeUnknownException`. Read the stream, or run the append condition's query, before sending the append again.
- After an append has read a result row, the store does not send the statement again. A cancellation after that point is handled the same way. If a later read cannot tell whether the rows were saved, the call throws `AppendOutcomeUnknownException`. Read the stream, or run the append condition's query, before sending the append again.

#### Live subscriptions

- Postgres subscriptions wake up through LISTEN and NOTIFY. Each append sends a wake-up in its transaction when `NotifyOnAppend` is true (the default). One listener per store uses `ListenConnectionString`, or `ConnectionString` when that is not set. While the listener is connected, subscribers also read every `BackupPollInterval` (default 1 second). When it is not, they read every `PollOnlyInterval` (default 100 milliseconds). Behind a transaction pooler the store logs one warning and only polls. A read that fails for a moment is tried again. A wrong host or a TLS error ends the subscription with `EventSubscriptionFailedException`. `PostgresNotificationQueueHealthCheck` reports how full the notification queue is. The Postgres package page has the details.

#### Projections, snapshots, the single-runner lock, and rebuild

- `LawnDart.Projections.Lightweight.Postgres` stores projection views and checkpoints. `AddPostgresProjectionStores` and `InitializePostgresProjectionStoresAsync` follow the SQL Server registration. The `default` context uses schema `lawndart`. Any other context uses its own name. Views are jsonb, so spacing and key order can change. The decoded view is the same. The runner saves the views and the checkpoint in one transaction. A failure leaves both as they were. A checkpoint save keeps the stored position when the new position is older.
- Postgres projections run one copy per node number unless `EnableSingleRunnerLock` is false. Two copies that share a node number: one runs, and the other waits and logs a warning. Give each copy its own node number. Stream splitting and the per-node global view id (`global:n0`, `global:n1`, and so on) are unchanged. On a direct connection the holder keeps a session lock. If that connection drops, or the database restarts, the holder drops its in-memory state and tries to take the lead again. The waiting copy takes over while it waits. Each new leader stores a higher epoch on the checkpoint row. A save is kept only when it carries the epoch that copy started with. A save from a copy that lost the lead is rejected. `LeaseDuration` (default 15 seconds), `LeaseRenewInterval` (default 5 seconds), and `LockProbeInterval` (default 2 seconds) can be changed. Point `ListenConnectionString` at Postgres directly, or at a session pooler, to take over as soon as the connection drops.
- `IAtomicProjectionFlush` and `IProjectionRunnerLock` are optional. The runner uses the single flush only when the view store and the checkpoint store are the same object. Otherwise it keeps two calls. SQL Server behavior is unchanged.
- A Postgres projection copy that loses its lock, or whose checkpoint save is rejected, drops its in-memory state and tries to take the lead again. It resumes from the stored checkpoint. It stops when the host stops. `LeadershipRetryDelay` (default 1 second) is the first wait. The wait doubles up to `LeadershipRetryMaxDelay` (default 30 seconds).
- Deleting a Postgres checkpoint clears the position and raises the epoch. The row stays. A save that still has the old epoch is rejected. A read does not show a checkpoint whose position is below zero.
- `RunnerLockMode` is `Auto` (the default), `SessionLock`, or `Lease`. Set `Lease` for any transaction pooler. `Auto` recognizes a pooler only by host name: port 6543, or a host containing `pooler` or `pgbouncer`. Any other host uses a session lock. The lock connection sends keepalives. `LockKeepAliveSeconds` (default 30), `LockTcpKeepAliveIdleSeconds` (default 30), `LockTcpKeepAliveIntervalSeconds` (default 10), and `LockTcpKeepAliveCount` (default 3) can be changed.
- A rebuild clears the checkpoint before it deletes the views. On Postgres both happen in one transaction. A runner that finds no checkpoint does not load stored views. It starts empty and replays.
- Postgres snapshots are opt-in with `WithSnapshots`. State is stored as bytes. The checksum is a SHA-256 of those bytes. A missing snapshot, a bad checksum, or a snapshot that cannot be read returns empty and the repository replays the events. A dynamic consistency boundary snapshot uses the same 64-character hash as SQL Server. The plaintext load tags are stored beside the hash.

#### Paged stream listing

- `ListStreamsAsync` returns one page of active streams for a network client or an admin tool. The page is ordered by stream id, character by character. Pass `NextPageToken` to read the next page. A token works only on the store that issued it, and only with the same filter. `pageSize` is 1 to 1000. The default is 100. `StreamListFilter` can limit the page by stream id prefix, tag, and aggregate type together. A stream created while you page is included when its id sorts after the last id already returned. Each stream id appears on at most one page. `GetStreamsByAggregateTypeAsync`, `GetStreamsByTagAsync`, and `EnumerateStreamIdsAsync` stay, and their order is undefined.
- SQL Server listing adds `Streams.StreamIdBin` (`StreamId` with the `Latin1_General_100_BIN2` collation) and a unique index on it. Pages read that index from the last stream id. A prefix with no letters matches those exact characters. A full-width digit (U+FF11) or a superscript (U+00B2) is not a plain digit. That prefix is one range on `StreamIdBin`. A prefix that contains letters follows the `StreamId` column collation: the first page reads the clustered stream id key, and a later page reads `StreamIdBin` from the token. `StreamTags` stores each stream tag with that stream id. The primary key is (`Tag`, `StreamId`). A trigger on `Streams` updates `StreamTags` when a row is inserted, when its tags or stream id change, and when the row is deleted, including a save from an older build. The trigger matches the stored stream id exactly. A change of spelling removes the old tag rows and writes the new ones. The aggregate type index is (`AggregateType`, `StreamIdBin`). `InitializeSchemaAsync` adds these objects when they are missing. It copies existing tags in batches after that lock is released, and only when that copy has not been recorded. The events stamp stays at format 4.
- Postgres listing pages by `(tenant_id, stream_id)`. A tag page reads `stream_tags` from the last stream id and loads each stream row from there. A prefix with three or more colon-separated parts limits the read to that tenant. The aggregate type index is `(aggregate_type, stream_id)`. `stream_tags` stores (`tenant_id`, `tag`, `stream_id`) in the same tenant hash buckets as `streams`. A trigger on `streams` updates `stream_tags` when a row is inserted, when its tags change, and when the row is deleted. Replacing the append function does not remove that trigger, so a save from an older build still updates the tag rows. `InitializeSchemaAsync` creates the table when it is missing and copies existing tags in batches after the schema lock is released. A later start does not copy them again. The format stamp stays at 1. Stream lists and stream counts include only active streams.

#### Also in this release

- A save that commits in this process wakes same-process subscriptions, live projection views, and the outbox processor. Each reader takes a ticket before it reads, then waits on that ticket or its existing poll interval, whichever comes first, and reads again from its own checkpoint. A save that commits after the ticket wakes the reader at once. The signal is the newest global position and carries no events. A missed signal still delivers on the poll timer. On the in-memory store that timer is `SubscriptionPollInterval` (default 1 second). Saves from another process are still picked up on the poll timer. Code outside the store can raise the same signal.

### Fixed

- In-memory stream id enumeration sorts character by character.

### Changed

- The build kit (`skills/BUILD_KIT.md`) targets LawnDart 0.7. A source build before the tag `v0.7.0-alpha.1` uses that same major and minor.
- The SQL Server packages reference `System.Security.Cryptography.Pkcs` 9.0.21 in place of 9.0.13 from `Microsoft.Data.SqlClient`.
- Docs call Eventhesis a separate product that can output slice JSON you use as a spec for building with LawnDart. Putting `Id` and `Timestamp` first is a style tip. Declaration order is not a runtime rule.
- Guides and API comments call the catalog token an event name, and `CodecId` the payload-format number. A typed read that cannot decode a stored record says what it refuses, in plain language.
- The shared backend contract tests cover the event log, event store, dynamic consistency boundary, tags, stream registry, subscriptions, read horizon, snapshots, outbox, inbox, checkpoints, and views. In-memory, SQL Server, and Postgres each run the tests they can. A test that needs a hook the backend does not have is skipped with a reason.

### Known limits

- The Postgres outbox and the inbox are not in this release. `EnableOutbox = true` is rejected when the store is built. Leave it false.
- On SQL Server, a stream id prefix that contains letters follows the `StreamId` column collation. The first page reads the clustered stream id key. A later page reads `StreamIdBin` from the token and applies the prefix, with no end bound. A prefix with no letters is one range on `StreamIdBin`.

## [0.6.0-alpha.3] — 2026-10-18

Upgrade SQL Server before the new process reads. The steps are in [Upgrading from 0.6.0-alpha.2](docs/packages/eventsourcing-sqlserver.md#upgrading-from-060-alpha2). Set `LawnDartOptions.ValidateNames` to false before `AddBoundedContext` to keep a bounded context name or tenant id that does not match `LawnDartNames.Pattern`.

### Breaking

- Bounded context names and tenant ids must match `LawnDartNames.Pattern` (`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`). A name starts with a letter or digit, then letters, digits, `.`, `_`, or `-`, and is at most 63 characters. The spelling is kept. A second context whose name differs only by case is still rejected. `Default` is rejected. The default context is `default`. Set `LawnDartOptions.ValidateNames` to false before `AddBoundedContext` to keep an existing name. A colon in a tenant id is still rejected, because a stream id is split on every colon. An invalid `X-Tenant-Id` header returns 400.
- A custom `IInboxStore` must implement `TryClaimAsync` and `ReleaseClaimAsync`. `TryClaimAsync` returns true only when this caller holds the key. Return false when the key is already processed inside the deduplication window, or a live claim is held. `ReleaseClaimAsync` drops a claim that has not been marked processed and leaves a processed key in place. Hosted reactors and processors claim before the handler and release when the handler throws.
- `Events.EventId` is unique. An append whose metadata `EventId` is already in the log throws `EventAlreadyAppendedException`, and the stored row stays. This applies to an app that sets `EventId` in metadata and sends that same id on a later append. Give each new event its own id. Catch `EventAlreadyAppendedException` when the call is a retry of an append that already landed. The in-memory log rejects that reuse the same way. A format 2 or 3 table has no `EventId` column, so the upgrade fills each row with `NEWID()` and the unique index succeeds. If the column is already there and two rows share an id, creating `UX_EventId` fails and the stamp stays put. Give those rows distinct ids and call `InitializeSchemaAsync` again.
- `InitializeSchemaAsync` upgrades a SQL Server events table stamped `LawnDart_SchemaFormat` 2 or 3 to format 4. It adds `Events.RowVersion`, creates `AppendFence`, sets `EventTags.Tag` to the `Latin1_General_100_BIN2` collation, and adds unique `Events.EventId`. The same call on the outbox writer upgrades outbox format 1 to 2 by adding nullable `ClaimedUntil`. `InitializeSqlInboxStoreAsync` upgrades inbox format 1 to 2 by making `ProcessedAt` nullable and adding nullable `ClaimedAt`. Existing rows stay. A missing stamp, or any stamp other than 2, 3, or 4 on events, 1 or 2 on the outbox, and 1 or 2 on the inbox, is a drop and recreate. The stamp does not move backward.
- SQL Server reads use a commit horizon. `GetCurrentSequenceAsync` returns the highest sequence below `MIN_ACTIVE_ROWVERSION()`. One unfinished write may hold that horizon for `ReadHorizonGracePeriod` (default 30 seconds). After that, readers move to committed rows past it and log a warning. `Timeout.InfiniteTimeSpan` waits until the write ends. A row that commits below that head logs an error in the process that moved the horizon.

### Added

- `ITagFormat` builds a tag from a type and an id. `AddLawnDart` registers `LowercaseTagFormat` (lowercase type, `Guid` format `D`, other ids unchanged) unless a format is already registered. Override it with `AddTagFormat<T>()` or `WithTagFormat<T>()`. `TagProvider` is an optional base class that takes that format. `WarnOnUnknownTag` (default true) logs once per tag type in that context when a queried tag does not round-trip through the format. Different ids of the same type share one warning. After 128 tag types, further unknown tag warnings in that context are suppressed. The check does not throw and does not change which events match. `FormatAggregateFallbackTag` (default false) formats the aggregate fallback tag. Leave it false on a store that already has `{Type}:{id}` tags. Those events stay under the old tag.
- `QueryResult.TypesResolved` and `EventLogQueryResult.TypesResolved` are false when a queried event type is still unknown after the store reloads its type map. An empty result then does not mean the range was empty.
- `SqlServerEventStoreOptions.ReadHorizonGracePeriod` (default 30 seconds) is how long one unfinished SQL Server write may hold the read horizon. After that, readers move to committed rows past it and log a warning. `Timeout.InfiniteTimeSpan` waits until the write ends. A row that commits below that head logs an error in the process that moved the horizon.
- `OutboxClaimLease` (default 30 seconds) is how long an outbox claim hides a row. `InboxClaimLease` (default 30 seconds) is how long an inbox claim blocks a second delivery. `TimeSpan.Zero` expires either claim at once.

### Changed

- Tag equality is ordinal. `Customer:ABC` and `customer:abc` are different tags on SQL Server reads, SQL Server subscriptions, and the in-memory store.
- `IEventStore` and `IEventLog` have the same members as 0.6.0-alpha.2. `QueryResult.TypesResolved` and `EventLogQueryResult.TypesResolved` are new properties and default to true, so an existing constructor call still compiles.
- [Tagging](docs/TAGGING.md) treats the context `ITagProvider` as the source of tag strings. Load queries, `Emit`, and append fences use that same lowercase format (`student:{id}`). A different spelling does not match.

### Fixed

- A SQL Server stream id prefix treats `_`, `%`, and `[` as literal characters. `acme_west:` does not match `acmeXwest:`. The query uses the `StreamId` column collation, so the prefix can seek that index. A new database is case-insensitive. The in-memory store matches with ordinal ignore-case.
- A SQL Server stream id longer than 255 characters throws `ArgumentException` before the write. `Events.StreamId`, `Streams.StreamId`, and `EventSnapshots.StreamId` are `NVARCHAR(255)`.
- An append is not retried after `Commit` has been attempted. If that commit's reply is lost, the store reads the event ids back and returns the append that landed. Replaying the same event id fails with `EventAlreadyAppendedException` instead of writing a second row. A typed append uses `IEvent.Id` as that id, so one `EventMetadata` object can be passed to several appends.
- Outbox message ids are the event ids. A processor claims outbox rows (`UPDLOCK, READPAST`) for 30 seconds, so two processors do not publish the same row. A failed publish releases the claim.
- Inbox delivery claims the message key before the handler runs. A second delivery does not run the handler while that claim is live. A failed handler releases the claim.
- A failed event subscription completes with `EventSubscriptionFailedException`. Cancellation and dispose still complete the channel without an error.
- A projection joins the shared event pipe under the pipe lock, so an event fanned out during the join is not skipped.
- SQL Server subscription catch-up reads one page at a time and moves its scan cursor to the highest position it examined.
- A SQL Server subscription or projection reads an earlier append that commits after a later sequence, including when `READ_COMMITTED_SNAPSHOT` is on, while that append stays inside `ReadHorizonGracePeriod`.
- A SQL Server reader in another process sees an event type that was first written elsewhere. It reloads `EventTypes` on a cache miss. A projection does not checkpoint past a type that is still unknown.

## [0.6.0-alpha.2] — 2026-10-16

### Breaking

- Queue names changed. On RabbitMQ, drain the old queues, delete the old exchanges and queues, or use a fresh vhost. A broker will not change an existing exchange type. On Amazon SQS, delete the old `{topic}--{subscription}` queues. SQS will not rename a queue.

### Changed

- RabbitMQ uses one quorum queue per subscription. The queue name is the subscription name. It is bound to each event type that subscription handles. Set `QueueLayout` to `EventType` for one queue per event type, named `{subscription}.{event-type}`.
- RabbitMQ retry and dead-letter resources are one set per subscription in both layouts. The names are `{subscription}.retry` (a direct exchange and a quorum queue), `{subscription}.delay`, `{subscription}.dlx`, and `{subscription}.dlq`. The delay and dead-letter exchanges route by event type name.
- Amazon SQS queue names start with the subscription. The queue is `{subscription}--{topic}`. The dead-letter queue is `{subscription}--{topic}--dlq`. Both must fit in 80 characters. A longer name is rejected. There is no shortened or hashed form.

## [0.6.0-alpha.1] — 2026-10-15

### Breaking

- Add `[EventTypeName("token")]` to every event a reactor, an event processor, or the in-memory transport publishes or subscribes. In 0.5.0-alpha.1 the class name was used in logs and the CLR type was the subscription key, and the attribute was not required. A missing name fails when that consumer starts. The class name is not the message type.
- A failed in-memory handler runs again until `MaxDeliveryAttempts` (default 5). In 0.5.0-alpha.1 the handler ran once and the exception was thrown on that call. Dead-letter handling is off unless `DeadLetterFailedMessages` is set. After the last attempt the exception is thrown, so the outbox keeps the row. Set `MaxDeliveryAttempts` to 1 for a single try.

### Added

#### LawnDart.Messaging

- `MessageTypeNames.Require` reads `[EventTypeName]`. Host startup checks that token, transport settings, and topology setup.
- `ITopicMapper` maps a declared event type to a topic or exchange. The default is one topic per `[EventTypeName]`. `GroupTopicMapper`, `PrefixTopicMapper`, `SharedTopicMapper`, and `DelegateTopicMapper` group types. `SanitizingTopicMapper` replaces each period with a hyphen and leaves the default mapper unchanged. Startup rejects two declared names that sanitize to the same topic unless the inner mapper already sends them to one topic.
- `MessagingJson.Options` is the JSON setting for broker message bodies and the outbox publisher. Property names are PascalCase. Reads ignore case. Null values are omitted. That matches the outbox publisher settings in 0.5.0-alpha.1.
- `MessageHeaders` names the envelope headers: message id, type, correlation, causation, user, tenant, enqueued time, a `header.` prefix for custom headers, the outbox headers (`outbox.streamId`, `outbox.sequencePosition`, `outbox.eventType`), and the W3C trace headers. The three outbox header strings are the ones the 0.5.0-alpha.1 publisher wrote.
- `MessageTransportOptions` sets the subscription name, concurrency, prefetch, max delivery attempts, and dead-letter handling. `DeadLetterFailedMessages` defaults to false.
- `IMessageTopologySetup` creates topics, queues, or exchanges when `SetupTopology` is true. Startup skips that step when the flag is false.
- `IMessagePreHandler` runs before the message handler on each delivery attempt. Register it with `AddMessagePreHandler`.
- `LawnDart.Messaging.Testing` ships `MessageTransportConformanceTests`. The in-memory transport passes that suite.

#### LawnDart.Messaging.InMemory

- Publish and subscribe require `[EventTypeName]`. A failed handler runs until `MaxDeliveryAttempts` (default 5). With dead-letter handling left off, the last failure is thrown. Set `DeadLetterFailedMessages` to park the message on `IDeadLetterQueue` and return.

#### LawnDart.Messaging.RabbitMQ

- `LawnDart.Messaging.RabbitMQ` publishes and consumes through RabbitMQ (`AddRabbitMqTransport`). It first ships in 0.6.0-alpha.1. The exchange comes from `ITopicMapper`. The routing key is the declared event type name. Publish declares the exchange. Consumers declare their queue.
- `UnroutablePublish` defaults to `Warn`. A publish that reaches no queue logs a warning and returns. It is not recorded on `messaging.publish.duration`. It increments `messaging.publish.errors` with `messaging.publish.outcome` set to `unroutable`. Set `UnroutablePublish` to `Throw` when the caller should see that failure.
- A failed delivery waits on a retry queue (`RetryDelay`, default 5 seconds) and then returns to the same queue. A cancelled delivery uses that wait and does not increment the attempt count. With dead-letter handling on, a message that used its attempts is nacked to a dead-letter exchange. With it off, the message stays on the queue and the wait still applies.
- `OperationTimeout` (default 30 seconds) is how long to wait for automatic connection recovery before opening a new connection. The subscription concurrency limiter is disposed with the transport.

#### LawnDart.Messaging.AzureServiceBus

- `LawnDart.Messaging.AzureServiceBus` publishes and consumes through Azure Service Bus (`AddAzureServiceBusTransport`). It first ships in 0.6.0-alpha.1. The topic comes from `ITopicMapper`. Each subscriber has one subscription on that topic. Connect with a connection string, a fully qualified namespace and a token credential, or a `ServiceBusClient` already registered.
- Publish sets `lawndart_target` to `*` and `lawndart_type` to the declared event type. A message with no `lawndart_target` reaches every subscription that accepts the event type. A message with no `lawndart_type` still matches the type clause. A retry sets `lawndart_target` to the subscription that failed and keeps `lawndart_type`.
- The subscription rule lists every recorded type for that topic before those handlers subscribe. A later subscribe does not drop a type. A filter change, including the move from a rule that only tests `lawndart_target`, creates the new rule before it deletes the old one. Two hosts that update the same rule both complete: a rule name that already exists is read again, and a rule with the same filter counts as success. `ReplaceRouteRule` rebuilds the rule from the types this process recorded. The default leaves types from an earlier deploy on the rule.
- A recorded type with no handler waits `RetryDelay` up to `MaxHandlerDeferrals` (default 12). Each wait increments `messaging.deferred`. From the third wait a warning is written. After the cap, the wait counts as a failed attempt.
- A failed delivery is scheduled again after `RetryDelay` (default 5 seconds) for that subscription only. A cancelled delivery uses that same wait. `BrokerMaxDeliveryCount` defaults to 2000. The emulator accepts 1 to 10. With dead-letter handling on, a message that used its attempts is dead-lettered on the subscription. With it off, the message is scheduled again and the wait still applies.
- `Dispose()` blocks the caller for up to `OperationTimeout` (default 30 seconds) and then returns. The connector logs a warning when that wait ends first. Prefer `DisposeAsync`.

#### LawnDart.Messaging.AwsSqs

- `LawnDart.Messaging.AwsSqs` publishes and consumes through Amazon SQS (`AddAwsSqsTransport`). It first ships in 0.6.0-alpha.1. SNS fans each topic out to one queue per subscription, with raw message delivery. The topic comes from `ITopicMapper`. Connect with `Region` or `ServiceUrl` (LocalStack). Credentials come from the AWS SDK default chain. An `IAmazonSQS` and `IAmazonSimpleNotificationService` already registered are kept. FIFO queues and topics are not supported.
- Publish sets `lawndart_type`. User, tenant, and custom headers travel in `lawndart-headers`, because SNS and SQS allow 10 message attributes. When several types share a topic, the filter is `lawndart_type` equal to a handled type, or the attribute missing. The filter only grows unless `ReplaceRouteRule` is set. After a write, the transport waits a short jittered delay and reads the policy again, three times, and merges a stale write. A write that lands after that last read waits for the next subscribe. An SNS subscribe that returns `InvalidParameter` and "already exists" is read again and merged. The filter allows 150 values. The missing-attribute match counts as one.
- A failed delivery is sent again to that queue after `RetryDelay` (default 5 seconds, at most 15 minutes). It is not published to the topic. A cancelled delivery uses that wait and does not count an attempt. While a handler runs, visibility is extended at about half of `VisibilityTimeout` (default 30 seconds), up to 240 times. A failed extension is logged.
- With dead-letter handling on, a message that used its attempts is sent to `{topic}--{subscription}--dlq`, and the source queue has an SQS redrive policy. `MaxReceiveCount` defaults to 10. With dead-letter handling off, LawnDart does not set a redrive policy. A crash returns the message after the visibility timeout and the attempt count is unchanged.
- An SQS or SNS message over 256 KiB, including attributes, is rejected before publish and before a retry send. A retry that cannot be sent is dead-lettered when that handling is on, and deleted when it is off.

#### Outbox

- The `LawnDart.Outbox` meter counts `outbox.publish.failures` and `outbox.deadlettered` on the outbox processor's warning paths.

#### Telemetry

- The `LawnDart.Messaging` meter counts `messaging.publish.duration`, `messaging.consume.duration`, `messaging.publish.errors`, `messaging.inbox.duplicates`, `messaging.delivery.retries`, `messaging.deferred`, and `messaging.deadlettered`. A retry is a debug log and a `messaging.retry` span event. A deferral is a `messaging.deferred` span event. A dead-letter is a warning and a `messaging.deadlettered` span event, and the span status is Error. An unroutable publish increments `messaging.publish.errors` with `messaging.publish.outcome` set to `unroutable` and is not recorded on `messaging.publish.duration`.

### Changed

- Reactor and event processor logs, inbox duplicate counts, and handler spans use the declared event type name. In 0.5.0-alpha.1 they used the class name.
- The build kit (`skills/BUILD_KIT.md`) targets LawnDart 0.6, matching the 0.6.0-alpha.1 packages.

### Documentation

- The README shows the in-process, RabbitMQ, Azure Service Bus, and Amazon SQS transports, how to install them, and a minimal registration for each. Pick one registration. RabbitMQ, Azure Service Bus, and Amazon SQS first ship in 0.6.0-alpha.1.
- [Message transports](docs/MESSAGE_TRANSPORTS.md) covers retry delay, attempt counting, dead-letter handling, topic mapping, and the broker limits.
- [Telemetry](docs/TELEMETRY.md) lists every LawnDart meter and activity source.
- [Custom message transport](docs/CUSTOM_MESSAGE_TRANSPORT.md) explains how to write a transport against the shared pieces.
- The outbox guide registers the publisher with the in-process transport, RabbitMQ, Azure Service Bus, and Amazon SQS. `DeadLetterFailedMessages` stays off unless you set it. A publish that throws leaves the outbox row in place.
- The SQL inbox readme names those transports. The inbox package replaces the inbox store. The transport you registered stays.

## [0.5.0-alpha.1] — 2026-10-06

### Fixed

- Reactor and task-processor command dispatch creates a DI scope, so a scoped `AuthorizationService` resolves when the handler loads an aggregate.
- The Shop demo loads cancel and ship on the buyer's order stream. A seller can cancel only their own orders. Paying an order requires `Order.Pay`. A repeated order id fails before stock is reserved.
- A SQL Server append that loses the events-table key throws `ConcurrencyException` with the expected and actual stream version.
- Hosted reactor and processor inbox keys hash the consumer type's full name, so a long or generic name stays within the SQL Server 256-character limit. A message marked with the previous key can run once more.
- The InMemory subscriptions demo resets a checkpoint outside `[0, head)`, including one left by a partial write, so a second run finishes.
- Projection telemetry docs name the read-source tags `memory` and `sql`.
- Two reactors or processors that handle the same message no longer share one inbox entry; each consumer deduplicates on its own.
- Projection store API docs name the shipped stores (InMemory and SQL Server) only.
- Configured schema, table, constraint, and index names that contain `]` or `'` are escaped before they are placed in SQL text.
- The tenant prefix check on a stream id uses an ordinal comparison.
- The BDD testing guide links to `build-kit/library-dcb-slice.json`.

### Added

- An ECommerce console demo (`demos/LawnDart.Demo.ECommerce`) runs cart and order scenarios as aggregates, DCB, a hybrid of both, and EDA, on InMemory or SQL Server. The SQL path also runs the transactional outbox, including a dead-letter reset.
- A Shop demo (`demos/LawnDart.Demo.Shop`): Blazor UI over aggregates, DCB stock reservation, a reactor chain, permissions, and tenant-prefixed streams. InMemory by default, SQL Server by launch profile.
- A SQL Server subscriptions demo (`demos/LawnDart.Demo.SqlServerSubscriptions`) shows catch-up then poll-backed live delivery.
- An InMemory subscriptions demo (`demos/LawnDart.Demo.InMemorySubscriptions`) shows catch-up then live delivery with a client checkpoint.
- A multi-context demo (`demos/LawnDart.Demo.MultiContextInMemory`) runs two bounded contexts with separate InMemory stores in one host.
- Dead-lettered outbox messages can be reset with `ResetDeadLetteredAsync` or `ResetAllDeadLetteredAsync`. The outbox processor republishes them on its next poll with the same message id.
- `LawnDart.Messaging.SqlServer` stores inbox deduplication in SQL Server (`AddSqlInboxStore`), so duplicate deliveries are dropped across restarts and instances.
- `AGENTS.md` is the instruction file for coding agents in this repository. A cloud agent commit includes `Signed-off-by: Cursor Agent <cursoragent@cursor.com>`.
- [Metadata](docs/METADATA.md) covers `MessageContext`, `CommandMetadata`, `EventMetadata`, and what the default provider fills.
- A DCB Library sample (`samples/Library.Dcb.Domain`) implements the same book intents as a `BookLoan` entity that spans book and member. Input is `build-kit/library-dcb-slice.json`.
- The build kit has `lawndart-testing` and `lawndart-reactions` skills.
- Academy WebApi issues a demo JWT at `POST /token`.

### Changed

- The outbox guide keys `IOutboxWriter` by bounded-context name. A dead-letter reset runs the consumer again after the inbox window expires.
- Academy WebApi's SqlServer profile stores projection views in SQL Server, writes the transactional outbox, and creates event-store, outbox, and view tables at startup.
- Academy's SqlServer profile creates event-store and outbox tables at startup and publishes through the transactional outbox.
- `Library.Host` `AddSqlLibrary` registers SQL projection stores, the loan-notice reactor, a SQL inbox, and the outbox. `InitializeSqlLibraryAsync` creates those tables.
- `IOutboxWriter` has two new members. Custom outbox writers must implement them.
- README and Why say the event store, views, and checkpoints swap to SQL Server by DI. Message transport and inbox stay in-process. When the outbox is on, SQL Server rows commit with events.
- The CES matrix and glossary describe the four unhosted cells as planned for a later release, with no public type until a host exists.
- Academy demo tokens expire after 8 hours and are checked for issuer, audience, and lifetime. The built-in signing key is used only in Development.
- Library awaits resume without capturing the caller's synchronization context.
- The skill kit frozen surface lives on `lawndart-host-setup`. Aggregate load is `GetOrCreateAsync`. DCB load is `GetOrCreateEntityAsync`. Projection scopes include `[MultiStreamProjection]`.
- A store-backed second bounded context in `Library.Host` registers `WithEventTypes`.
- [BDD testing](docs/testing/BDD_TESTING.md) excerpts `DcbSpec` from the Library DCB sample.
- Command HTTP endpoints map success to 202, failed authorization to 403, `ConcurrencyException` to 409, and `DomainException` to 422.
- Guides lead with what LawnDart is and what to do.

## [0.4.0-alpha.7] — 2026-09-17

### Changed

- Log frames (`AppendEvent`, `RecordedEvent`, `OutboxMessage`) store a codec id (`byte`) instead of a MIME string. `IEventSerializer.ContentType` is still the plugin name; `EventCodec` maps it to the id. `0` is rejected; `255` is opaque and does not hydrate on the typed path.
- The event-type catalog is per bounded context and `WithEventTypes` is required. There is no process-wide resolver and no FullName / simple-name read alias. An unknown token fails closed.
- The core `LawnDart` package no longer depends on MemoryPack. `EventMetadata` is System.Text.Json only. MemoryPack remains an optional session codec (`EventCodec` id `2`) for event payloads.
- SQL Server stores one `EventData` (`VARBINARY`) payload and a `CodecId` (`TINYINT`). `SchemaVersion` and `CodecId` have no column defaults. Opening an older events table throws and names drop-and-recreate. A `{table}_Readable` view is created for SSMS.
- SQL Server DCB queries and append-condition fences always use the `EventTags` table. `UseEventTagsTable` is gone. `Events.Tags` is a read projection only.
- SQL Server stores the family token in an `EventTypes` lookup and `Events.EventTypeId`. Type filters are integer seeks. Opening a format-1 events table throws and names drop-and-recreate.
- SQL Server outbox rows store payload bytes and a `CodecId`. `SchemaVersion` and `CodecId` have no column defaults. Opening an older outbox table throws and names drop-and-recreate. `EnableOutbox` writes rows even when no writer is injected.
- Schema changes are a wipe before 1.0. An older events or outbox table is not migrated in place.

### Removed

- `EventTypeNameResolver`, `EventTypeCatalog.Shared`, and the parameterless `EventTypeCatalog` constructor.
- `AppendEvent.ContentType`, `AppendEvent.DefaultContentType`, and MIME string properties on `RecordedEvent` and `OutboxMessage`. `OutboxMessage.Payload` is bytes, not a string.

## [0.4.0-alpha.6] — 2026-09-17

### Added

- `LawnDart.Analyzers` reports event schema versioning mistakes at `dotnet build`: two currents for one token (`LDT001`), a multi-type family with no `current: true` (`LDT002`), and an incomplete upcaster chain (`LDT003`). One-arg `[EventTypeName("token")]` is not a diagnostic. Warmup is still the runtime authority.

## [0.4.0-alpha.5] — 2026-09-16

### Fixed

- CI and release run `Category=Integration|Category=Contract` on the SQL Server, Lightweight, and backend-contract test projects instead of the whole solution, so a passing filtered run is not failed by assemblies with no matching tests.

## [0.4.0-alpha.4] — 2026-09-16

### Added

- `EventTypeCatalog.Materialize` builds a scoped immutable catalog. Typed resolve is family token plus `SchemaVersion`. `[EventTypeName(token, version: n, current: false)]` marks a historical or current schema. One-arg `[EventTypeName("token")]` is still version 1 and implicitly current when it is the only type for that family.
- [Event schema versioning](docs/EVENT_SCHEMA_VERSIONING.md) is the consumer guide: family tokens, first-class `SchemaVersion`, upcast on read, the fail-closed matrix, expand-contract deploy, and how to implement `IEventLog`.
- Typed reads throw dedicated `EventHydrationException` types when the stored version is newer than this process, the family is unknown, a historical type is missing, the content-type does not match, or the payload will not deserialize. Log and raw copy paths still return the frame. Lightweight projections back off five seconds on a stuck sequence; there is no skip override.
- `IEventUpcaster<TTo, TFrom>` and `WithUpcasters` register an upcast chain (v1 → v2 → v3). Warmup fails if any historical version cannot reach current. There is no downcast API.

### Changed

- `WithEventTypes` registers that catalog per bounded context. Two contexts do not share a mutable global catalog. `EventTypeNameResolver` remains a process-wide compatibility wrapper.
- Typed append rejects a historical CLR type for a family the catalog already knows. This process writes only its current type. The log still accepts frames from older binaries.
- Typed append stamps `SchemaVersion` on the log frame from the current CLR type and mirrors it onto `EventMetadata`. Hydrate reads the frame, not the metadata blob. Missing or zero version is `1`.
- Typed hydrate deserializes the stored version's CLR type, then upcasts to this process's current type. A missing hop throws `MissingEventUpcasterException`. The outbox publisher uses the same `EventSession` path. Log and raw copy still return the stored frame.
- The library `Book` aggregate throws `DomainException` for rule violations. Learning-path and testing docs assert `ThenThrows<DomainException>()`.
- Docs no longer mention the removed `IMessage` marker. Commands are `ICommand`; events are `IEvent`.

## [0.4.0-alpha.3] — 2026-09-16

### Added

- Third-party stores implement `IEventLog` (`AppendEvent` in, `RecordedEvent` out). Application code still uses `IEventStore`; that typed session is unchanged.
- The InMemory → SQL contract (`Category=Contract`) also covers the event log: the same payload on append/read, token and tag query without hydrate, and a host that has not registered event CLR types.
- `RawRecordedEvent` implements `IRawEvent` over a recorded frame. A host without the CLR event type appends and copies through `IEventLog`; typed hydrate still fails closed.
- [Why LawnDart](docs/WHY.md) contrasts LawnDart with Marten, Cratis, and Axon, and names the supported scope as a closed set (InMemory, SQL Server, in-process, `net10.0`).
- The library domain (`samples/Library.Domain`) is the canonical reference slice: a `Book` aggregate whose decision state (`BookState`) is not the catalog view (`BookCatalogView`), with three given/when/then specs in `samples/Library.Domain.Tests`.
- `build-kit/library-slice.json` is the canonical demo input. Skills excerpt host and domain snippets from `samples/Library.Domain` and `samples/Library.Host`. CI compiles the slice and runs its GWT tests on every change.
- `skills/BUILD_KIT.md` is the agent entry point for the in-repo build kit. It declares `Targets LawnDart 0.4`; CI fails if MinVer's major.minor is not that pair. Eventhesis is documented as one adapter over a generic slice spec, not as the kit's definition.

### Changed

- `IEventSerializer` now reads and writes `ReadOnlyMemory<byte>` (UTF-8 JSON by default). `EventSession` maps `IEvent` to `AppendEvent` and hydrates `RecordedEvent` so a store does not resolve CLR types.
- InMemory stores recorded events: append serializes, read hydrates a new instance. Mutating an appended event or its metadata is not visible on the next read.
- SQL Server stores recorded events: new payloads go to `EventPayload` (`VARBINARY`); old `EventData` (`NVARCHAR`) rows still read. `SchemaVersion` is a first-class column. The backend does not resolve CLR types.
- `IEventStore` is a typed adapter over `IEventLog`. InMemory and SQL Server implement the log; subscriptions hydrate in the adapter. A fail-closed hydrate does not advance the typed cursor.
- `IRawEvent` docs no longer name `OpaqueEvent` or `UnknownEvent` as LawnDart types. The catalog still rejects `IRawEvent`.
- SQL Server outbox rows copy the appended frame (family token, UTF-8 payload/metadata text, `SchemaVersion`, and `ContentType`) in the same transaction, instead of re-serializing a CLR event. Existing outbox rows without those columns read as version `1` and `application/json`. The message-transport publisher resolves types through the event catalog (token + schema version), not a private token-only map.
- Skills, Quickstart, and the package map state that InMemory serializes on append and that third-party stores implement `IEventLog`. `IEventSerializer` is documented as `ReadOnlyMemory<byte>`.
- The README, docs site landing, Start Here, and Overview lead with the same sentence: LawnDart is the .NET runtime that event-modeled systems compile into. The README quick start is a complete Counter — command, event, aggregate, `HandleCommandAsync`, and read-back — compiled in CI.
- Learning-path steps 2–4 teach the library `Book` domain. Snippets are excerpted from `samples/Library.Domain`. The README and Quickstart keep the short Counter.
- Snapshot docs state replace-in-place retention (one row per stream, no scavenge) and the strategy constructors from source. A dropped or bad snapshot costs replay time; the log stays the source of truth.
- The command–event–state matrix lives on [CES matrix](docs/CES_MATRIX.md) as the shapes an event model compiles into. Five cells are hosted; four are roadmap with no public type. Other pages link there instead of repeating the grid.
- Academy’s README points at the CES matrix instead of implying every From×To cell is hosted.

### Fixed

- `AddLawnDart` registers a default `AmbientTenantContextProvider` so `UseInMemory()` can resolve `IAggregateRepository` without a hand-written tenant registration. `RequireTenantId = false` hosts copy-paste as documented.

## [0.4.0-alpha.2] — 2026-09-14

### Added

- `UseInMemory()` registers an in-memory `ISnapshotStore` / `IDcbSnapshotStore` (replace-in-place) and an `IOutboxWriter`. In-memory hosts can persist snapshots and run the outbox processor without SQL Server.
- Third-party stores construct repositories through `EventSourcingRepositories` and register the write path with `AddSnapshotWriteInfrastructure`. The public constructors omit the snapshot write queue; without this seam a custom `Use*` host silently stops writing snapshots.
- A contract test runs the same application against InMemory and SQL Server (Testcontainers). The swap covers command dispatch, event persistence, aggregate reload, projection materialisation, and read-back. Outbox and subscriptions are not part of that guarantee.

### Changed

- Snapshot writes capture committed state on the calling thread, then enqueue wait-free onto a bounded channel (`DropOldest`). A hosted consumer performs the store I/O. A full channel drops the oldest pending write, increments a drop counter, and degrades `SnapshotWriteHealthCheck`. Store failures increment a failure metric and the same health check. `HandleCommandAsync` never waits on snapshot I/O and is not failed by a drop or a store error.

## [0.4.0-alpha.1] — 2026-09-14

### Added

- `WithCommandHandlers<TMarker>()` and `WithEventTypes<TMarker>()` register from the marker type's assembly. Prefer these over `Assembly.GetCallingAssembly()` fallbacks.

### Changed

- `AddLawnDartHttpCommands` no longer registers `ICommandHandler<T>`. Register handlers once with `WithCommandHandlers<TMarker>()` (or `WithCommandHandlers`) on the bounded context. The `"default"` context still resolves handlers unkeyed via an alias built through `ContextServiceProvider`. A scan that finds no handlers or event types fails at warmup and names the scanned assembly (and `Assembly.GetCallingAssembly()` when that fallback chose it).
- `AggregateSpec` assertion failures throw `BddSpecAssertionException` instead of `InvalidOperationException`. The new type does not derive from `InvalidOperationException`, so `Assert.ThrowsAsync<InvalidOperationException>(() => spec.RunAsync())` no longer passes when the spec itself failed. `ThenThrows<T>()` now matches derived exception types, not only an exact type.
- Messaging and authorization docs name only implementations shipped in these packages: `InMemoryMessageTransport` and `AddHttpAuthorizationContext`. Storage docs name `UseInMemory` and `UseSqlServer` only.

### Removed

- The four unhosted CES interfaces (`ICommandDelegator`, `IDownstreamActivity`, `IEventGenerator`, `IStateTransformer`). They had no host and no implementation. `IProjector<TState>` stays.
- `ProjectionDescriptor.UseRedis`. It was never read and defaulted to `true`.
- `MessagingOptions.ServiceBusConnectionString`. It was never read; these packages do not ship a Service Bus transport.

### Fixed

- Docs site links no longer point at the repo-root README (that file is not part of the DocFX build).

## [0.3.0-alpha.1] — 2026-09-10

### Added

- `EventMetadata` and `CommandMetadata` carry `TraceId` and `SpanId` (W3C hex).
- `AmbientMessageContext` publishes inbound `MessageContext` for metadata capture without changing `ICommandHandler<T>`.
- `MessageTrace` starts or continues a W3C Activity from `traceparent` and writes cheap `correlation_id` / `messaging.message_id` tags.

### Changed

- `CaptureCommandMetadata` reads `Activity.Current` and ambient `MessageContext` for correlation, causation, tenant, user, and W3C trace ids. Without a trace it still mints a correlation id.
- `ContextAwareCommandDispatcher` uses the inbound `MessageContext` (ambient publish + `traceparent` Activity) before `HandleAsync`.
- `HandleCommandAsync` sets envelope `CausationId` to the command id when the caller left it unset. Correlation is not copied from causation.
- HTTP command endpoints continue `traceparent`, publish ambient `MessageContext`, and may assign `ICommand.Id` from `Idempotency-Key` when the body omits it.
- HTTP authorization context uses the W3C trace id, not `HttpContext.TraceIdentifier`, as `CorrelationId`.
- Messaging hosts start Activity from inbound `traceparent` before handle. Outbox publish copies `TraceId` / `SpanId` / `traceparent` onto `MessageContext.Headers`. `CreateChild()` overlays the current span's trace headers.
- Event enrichment copies `IEvent.Timestamp` onto the envelope. It no longer overwrites business time with `DateTime.UtcNow`. `CommitTimestamp` is still set only at append. Time-travel (`toTimestamp`) uses envelope `Timestamp`.
- Event type names stored on append are the `[EventTypeName]` catalog token. Register types with `WithEventTypes`. CLR `FullName` is not written; older FullName rows still resolve as a read alias. Missing attributes and duplicate tokens fail at warmup.
- Sellistix.Patterns consumes these packages at `0.2.0-alpha.2` instead of shipping a second Core.

### Removed

- The empty `IMessage` marker. `ICommand` and `IEvent` no longer inherit it. `IMessageTransport` is unchanged.

## [0.2.0-alpha.2] — 2026-09-08

### Added

- Core ships `PublicAPI.Shipped.txt`. Adding or removing a public member fails the build unless that file is updated. Store implementers must keep the documented `IEventStore`, `IStreamRegistry`, and `IEventStoreSubscriptions` methods.
- `IAggregateRepository` can load and create aggregates by `string streamId`. Guid overloads still build `{type}:{id}` / `{tenant}:{type}:{id}`.
- Aggregates and DCB entities can declare closed `Handle(TCommand)` methods. `HandleCommandAsync` uses those when `HandleAsync<TCommand>` is not overridden. An unknown command throws.

### Changed

- Academy aggregates use closed `Handle(TCommand)`. Quickstart copy-paste is `Handle(CreateCounterCommand …)` and reads state back.
- Host grammar docs and skills state the frozen surface: `ICommandHandler<T>` for HTTP/jobs, closed `Handle(TCommand)` on aggregates, `string streamId` loads, `ProjectionBase` + `IMultiStreamEntityResolver`, and `UseInMemory` / `UseSqlServer`.
- `ICommandDispatcher` now ships in Core (same `LawnDart.Messaging` namespace). EventSourcing registers `ContextAwareCommandDispatcher` from `UseInMemory` / `UseSqlServer` / `WithCommandHandlers` and no longer needs the Messaging package for that registration.
- Aggregate and DCB store-internal mutators (`SetStreamId`, `SetVersion`, `SetCommittedVersion`, `SetTags`, `SetConsistencyTags`, `SetConsistencyMarker`, `ClearPendingEvents`) are no longer public. Load through `GetOrCreateAsync` / `HandleCommandAsync`.
- Packages install from nuget.org with `--prerelease` until a stable version exists.
- CI and release run `Category=Integration` (SQL Server Testcontainers) after unit tests.
- Docs mark the CES matrix: five hosted cells (✅) and four planned interfaces (🔧) with no host.
- Docs table the intentional verb differences (`Apply` vs `Emit`, `Handle` vs `HandleCommandAsync`, `IReactor` vs `IDcbReactor`). These names stay.
- The four planned CES cells (`ICommandDelegator`, `IDownstreamActivity`, `IEventGenerator`, `IStateTransformer`) are experimental (`LAWNDART002`). There is no host; implementing them does not register or run them.
- `IProjector<TState>` is experimental (`LAWNDART001`) and is not the authoring API. Author `ProjectionBase<TView>` plus attributes; multi-stream views implement `IMultiStreamEntityResolver`.
- Projection docs: Lightweight authors `ProjectionBase`; `IProjector` is an optional unused stub. Eventhesis is described as slice JSON, not generated LawnDart types.

### Deprecated

- `HandleAsync<TCommand>` on aggregates and DCB entities. Declare `Handle(TCommand)` instead.

## [0.1.0-alpha.1] — 2026-09-07

### Removed

- Empty public type `LawnDartEventSourcingExtensions`. Registration stays on
  `AddBoundedContext(...).UseInMemory()` / `UseSqlServer()`.
- Unused `eventTypes` parameter on `BddTestContext.CreateInMemory`. The in-memory
  store does not need an event-type catalog.
- Unused `LawnDartOptions.AzureStorageConnection`. Nothing in the library read it.

### Added

- Monthly Dependabot updates for GitHub Actions, a `CODEOWNERS` file, and
  DocFX deploy to GitHub Pages on pushes to `main`. CodeQL is not enabled.
- `.gitattributes` normalizes text to LF in the repository and treats PNG
  and other image assets as binary.
- Quickstart and the first-aggregate learning-path step now run a command
  end-to-end and read the state back.
- Learning-path steps for DCB, reactions, and EDA testing include
  self-contained samples instead of pointers only.
- Package map at `docs/packages/README.md`, with a landing page per package.

### Fixed

- DocFX navbar uses a 64px transparent logo constrained to 32px instead of
  the 512px cream-backed mark, which overflowed the header.
- Doc samples for `IReactor.ReactAsync` and aggregate/DCB `HandleAsync` match
  the current signatures (`MessageContext`, `CancellationToken`).

### Changed

- Copyright and package author metadata name the legal entity as Sellistix LLC.
- `ContextAwareCommandDispatcher` docs now describe automatic registration
  via `UseInMemory` / `UseSqlServer` / `WithCommandHandlers`. There is no
  `AddContextAwareCommandDispatcher` method.
- Package versions are derived from git tags via MinVer. A tag of the form
  `v0.1.0-alpha.1` now produces packages at that version; untagged commits
  produce a deterministic prerelease suffix.
- The Academy console demo resolves `IEventStore`, `IAggregateRepository`, and
  `IDcbRepository` through the library's unkeyed `"default"` aliases instead of
  hand-written keyed bridges.

## [0.1.0-alpha] — 2026-08-20

### Added

- Happy-path packages: `LawnDart`, `LawnDart.EventSourcing`,
  `LawnDart.EventSourcing.SqlServer`, `LawnDart.Projections.Lightweight`,
  `LawnDart.AspNetCore`, `LawnDart.Authorization.AspNetCore`,
  `LawnDart.Messaging`, `LawnDart.Messaging.InMemory`, `LawnDart.Testing`.
- Academy console and WebApi demos on `UseInMemory()` (optional SQL profiles).
- Docs, learning path 1–8, Eventhesis contract, and `lawndart-*` agent skills.
- MIT license, SECURITY.md (`security@sellistix.com`), CI unit filter
  `Category!=Integration`.
