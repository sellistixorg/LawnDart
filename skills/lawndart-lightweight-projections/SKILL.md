---
name: lawndart-lightweight-projections
description: Register LawnDart Lightweight projections on InMemory, SQL Server, or Postgres. AddInMemoryProjectionStores, AddSqlProjectionStores, or AddPostgresProjectionStores, then WithProjections and MapProjectionQueries. Use when hosting a read model.
---

# Lightweight projections

Author `ProjectionBase<TView>` plus a scope attribute. Host with
`WithProjections` after the event store. Call `Add*ProjectionStores`
**before** `WithProjections`. Prefer the keyed `MapProjectionQueries(name)`
overload.

The single-runner lock is `IProjectionRunnerLock`. SQL Server registers `SqlProjectionRunnerLock`. Postgres registers `PostgresProjectionRunnerLock`. `EnableSingleRunnerLock` defaults to true on both. `LockProbeInterval` is how often the SQL Server lock retries a failed open. A save from a runner that lost the epoch throws `ProjectionLeadershipLostException` and writes nothing. `LeadershipRetryDelay` is the wait before the runner tries to lead again. `RebuildAsync` clears the checkpoint and deletes the views, checkpoint first.

Excerpt from `samples/Library.Host/LibraryHost.cs` (`AddInMemoryLibrary` / `MapLibraryHttp`):

```csharp
services.AddInMemoryProjectionStores("default");
```

```csharp
ctx.WithProjections(
    [typeof(LibraryCatalogProjection).Assembly],
    opts =>
    {
        opts.PollInterval = TimeSpan.FromMilliseconds(200);
        opts.CheckpointInterval = 100;
    });
```

```csharp
app.MapProjectionQueries("default");
```

## SQL Server

`AddSqlLibrary` calls `AddSqlProjectionStores("default", connectionString)` from
`LawnDart.Projections.Lightweight.SqlServer`. That registers one `SqlProjectionStore` as the view store and the checkpoint store. A flush writes the views and the checkpoint in one transaction. A rebuild resets the checkpoint and deletes the views in one transaction, checkpoint first.

Excerpt from `samples/Library.Host/LibraryHost.cs` (`AddSqlLibrary`):

```csharp
services.AddSqlProjectionStores("default", connectionString);
```

Tables are `projection_views` and `projection_checkpoints`. The default schema is `lawndart` for the `default` context and the context name otherwise. Format 7 is stamped in `schema_info` with component `projections`. An older layout throws `IncompatibleProjectionSchemaException` and changes nothing. Recreate the projection tables. Views rebuild from the event log.

`InitializeSqlLibraryAsync` creates the event-store, outbox, view, checkpoint,
and inbox tables before runners start. Run it from a deploy or admin step.
See [`lawndart-schema-setup`](../lawndart-schema-setup/SKILL.md) and `docs/SCHEMA_INITIALIZATION.md`.

`VerifySqlProjectionStoresAsync` checks the stamp and the tables. It does not create them.

## Postgres

Excerpt from `samples/Library.Host/LibraryHost.cs` (`AddPostgresLibrary`):

```csharp
services.AddPostgresProjectionStores("default", connectionString);
```

`PostgresProjectionStore` is the view store and the checkpoint store, so a flush writes both in one transaction. `InitializePostgresProjectionStoresAsync` creates the objects that are missing. Postgres projection setup has no format stamp. The Postgres projection table layout will change in a later release. Recreate those tables then.

See `docs/LIGHTWEIGHT_PROJECTIONS.md`.
