# LawnDart.Projections.Lightweight.SqlServer

SQL Server view store and checkpoint store for
`LawnDart.Projections.Lightweight`. Views and checkpoints survive a process
restart. One copy runs each projection for each node number.

Add this package when read models run on SQL Server. The projection host
stays in `LawnDart.Projections.Lightweight`.

SQL Server 2019 or later. CI runs the SQL Server tests on SQL Server 2019 (the oldest supported release) and on the current release. Set `LAWNDART_MSSQL_IMAGE` to point the tests at another image.

## Registration

```csharp
using LawnDart.Projections.Lightweight.SqlServer;

services.AddSqlProjectionStores("default", connectionString);
```

Call `AddSqlProjectionStores` before `WithProjections`. The `default` context
uses schema `lawndart`. Any other context uses its own name. Pass `schemaName`
to choose a different schema, including `dbo`.

`AddSqlProjectionStores` registers one `SqlProjectionStore` as `IViewStore`,
`ICheckpointStore`, and `IAtomicProjectionFlush`. A flush writes the views and
the checkpoint in one transaction. A rebuild resets the checkpoint and deletes
the views in one transaction. The checkpoint is cleared first.

The single-runner lock is on unless `EnableSingleRunnerLock` is false. The
copy that takes the lead holds a session application lock and stores a higher
`leader_epoch` on `projection_checkpoints`. A second copy with the same node
number waits. `LockProbeInterval` defaults to 2 seconds.

A save from a copy that started with an older epoch throws
`ProjectionLeadershipLostException`. The checkpoint transaction rolls back.
The row is unchanged by that save. `SaveCheckpointAsync` and
`SaveViewsAndCheckpointAsync` throw that exception to the caller.

The projection runner catches `ProjectionLeadershipLostException`, drops
that term, and clears its in-memory view. Stored rows stay. It waits
`LeadershipRetryDelay` (default 1 second) and tries to lead again. The wait
doubles after each loss, up to `LeadershipRetryMaxDelay` (default 30 seconds).
It stops when the host stops.

`DeleteCheckpointAsync` keeps the checkpoint row. It sets `last_position` to
-1, sets `total_events` to 0, and adds 1 to `leader_epoch`. A later save that
still has the old epoch throws `ProjectionLeadershipLostException`. Columns
are in [SQL Server tables](../SQL_SERVER_TABLES.md#projection_checkpoints).

Create the tables from a deploy or admin step, once per deploy. Normal app
startup does not run it. See
[Schema initialization](../SCHEMA_INITIALIZATION.md).

`provider` is the built service provider in your deploy step.

```csharp
await provider.InitializeSqlProjectionStoresAsync("default");
```

That call creates `projection_views` and `projection_checkpoints` and stamps
format 7 in `schema_info` with component `projections`. A later call leaves
the rows. An older layout throws `IncompatibleProjectionSchemaException` and
changes nothing. Recreate the projection tables. Views rebuild from the event log.

At startup, call `VerifySqlProjectionStoresAsync`. It reads the stamp, the
tables, `leader_epoch`, and `ix_projection_views_type_updated`. It does not
create or change them.

## Types

`SqlViewStore` stores one row per projection instance in `projection_views`.
`SqlCheckpointStore` stores one row per projection per node in
`projection_checkpoints`. `SqlProjectionStore` is both stores.
`SqlProjectionRunnerLock` is the single-runner lock. These types are in the
namespace `LawnDart.Projections.Lightweight.SqlServer`.

## Related

- [Package map](README.md)
- [Schema initialization](../SCHEMA_INITIALIZATION.md)
- [Lightweight projections](projections-lightweight.md)
- [Lightweight projections guide](../LIGHTWEIGHT_PROJECTIONS.md)
- [Backend selection](../BACKEND_SELECTION.md)
