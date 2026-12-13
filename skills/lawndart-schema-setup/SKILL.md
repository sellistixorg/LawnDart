---
name: lawndart-schema-setup
description: Initialize and verify LawnDart SQL Server and Postgres schemas from a deploy or admin step. Use when creating event store, outbox, projection, inbox, or snapshot tables.
---

# Schema setup

Schema setup is a deploy or admin step. Run it once per deploy, with a connection that can change the schema. The running app does not call it. A process that calls setup on every start writes the schema from the version it is running.

`UseSqlServer` and `UsePostgres` register the store. They do not create tables. `AddSqlProjectionStores`, `AddPostgresProjectionStores`, `AddSqlInboxStore`, and `AddPostgresInboxStore` register their stores. The matching initialize call creates the tables.

Calls in one schema can run in any order. They share `schema_info` and create that table only when it is missing. Two bounded contexts that resolve to the same schema throw when the second context is registered. Give each context its own schema, or leave `SchemaName` unset so each context uses its own name.

The default schema is `lawndart` for the `default` context and the context name for every other context. Set `SchemaName` to `dbo` to keep a store that already lives in `dbo`. If `SchemaName` is unset, initialize uses that default schema. When the default schema has no store and `dbo` still has one, initialize throws and tells you to set `SchemaName`.

`MigrationConnectionString` is the setup connection. When it is null, `ConnectionString` creates the schema.

`PositionPartitioning` and `PartitionSize` stamp position ranges. `EnsurePartitionsAsync` creates ranges. The steps are in `docs/POSITION_RANGES.md`. An earlier format, or a format 7 stamp with an older table layout, throws and changes nothing. Drop and recreate. See `docs/SCHEMA_INITIALIZATION.md`.

`VerifySchemaAsync` and `VerifySqlServerEventStoreAsync` read the stamp and the tables. They do not create objects. Call them from startup when you want a read-only check.

`WithSnapshots` is opt-in. Event store setup creates the snapshot tables when snapshots are registered.

## SQL Server library host

Excerpt from `samples/Library.Host/LibraryHost.cs` (`InitializeSqlLibraryAsync`):

```csharp
await sql.InitializeSchemaAsync(cancellationToken).ConfigureAwait(false);
await services.GetRequiredKeyedService<IOutboxWriter>("default")
    .InitializeSchemaAsync(cancellationToken)
    .ConfigureAwait(false);
await services.InitializeSqlProjectionStoresAsync("default", cancellationToken).ConfigureAwait(false);
await services.InitializeSqlInboxStoreAsync(cancellationToken).ConfigureAwait(false);
```

`SqlServerEventStore.InitializeSchemaAsync` creates the event store. The outbox writer creates the outbox. `InitializeSqlProjectionStoresAsync` creates `projection_views` and `projection_checkpoints` in the context schema and stamps format 7 in `schema_info` with component `projections`. An older layout throws `IncompatibleProjectionSchemaException` and changes nothing. `InitializeSqlInboxStoreAsync` creates the inbox. The default table name is `inbox`. Format 7 is stamped with component `inbox`. An earlier stamp throws `IncompatibleInboxSchemaException`.

## Postgres library host

Excerpt from `samples/Library.Host/LibraryHost.cs` (`InitializePostgresLibraryAsync`):

```csharp
await postgres.InitializeSchemaAsync(cancellationToken).ConfigureAwait(false);
await services.GetRequiredKeyedService<IOutboxWriter>("default")
    .InitializeSchemaAsync(cancellationToken)
    .ConfigureAwait(false);
await services.InitializePostgresProjectionStoresAsync("default", cancellationToken).ConfigureAwait(false);
await services.InitializePostgresInboxStoreAsync(cancellationToken).ConfigureAwait(false);
```

`PostgresEventStore.InitializeSchemaAsync` creates the event store, including the outbox table and snapshot tables. The outbox writer can run before or after that call.

Postgres projection setup has no format stamp. It creates the objects that are missing and replaces `save_projection_flush` with the function from the version that is running. Postgres inbox setup stamps format 1. The Postgres inbox table layout and the Postgres projection table layout will change in a later release. Recreate those tables then.

See `docs/SCHEMA_INITIALIZATION.md` and `docs/POSTGRES_HOSTING.md`.
