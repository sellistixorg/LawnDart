# LawnDart.Projections.Lightweight.SqlServer

SQL Server view store and checkpoint store for `LawnDart.Projections.Lightweight`.

SQL Server 2019 or later. CI runs the SQL Server tests on SQL Server 2019 (the oldest supported release) and on the current release. Set `LAWNDART_MSSQL_IMAGE` to point the tests at another image.

## What this project provides

- `SqlProjectionStore` (`IViewStore`, `ICheckpointStore`, `IAtomicProjectionFlush`, `IProjectionReset`)
- `SqlViewStore` and `SqlCheckpointStore`
- `SqlProjectionRunnerLock` (`IProjectionRunnerLock`)
- `AddSqlProjectionStores`, `InitializeSqlProjectionStoresAsync`, and `VerifySqlProjectionStoresAsync`

```csharp
using LawnDart.Projections.Lightweight.SqlServer;

services.AddSqlProjectionStores("default", connectionString);
```

The `default` context uses schema `lawndart`. Any other context uses its own name.
Pass `schemaName` to choose a different schema, including `dbo`.

One copy runs each projection for each node number. Set `EnableSingleRunnerLock`
to false to let every copy run.

Create the tables from a deploy or admin step, once per deploy:

`provider` is the built service provider in your deploy step.

```csharp
await provider.InitializeSqlProjectionStoresAsync("default");
```

That call creates `projection_views` and `projection_checkpoints` and stamps
format 7 in `schema_info` with component `projections`. A later call leaves the
rows. An older layout throws `IncompatibleProjectionSchemaException` and changes
nothing.

See [Schema initialization](https://github.com/sellistixorg/LawnDart/blob/main/docs/SCHEMA_INITIALIZATION.md).
