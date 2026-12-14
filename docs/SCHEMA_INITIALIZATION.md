# Schema initialization

Schema setup is an administrative step. Run it once per deploy from a deploy
job, a migration step, or an admin tool. That step uses a connection that can
change the schema. Normal app startup should not run it.

## What goes wrong at startup

A process that calls setup on every start writes the schema from the version
it is running. A host that restarts an older copy, or starts a node that
still runs older code, runs that older setup against a database the newer
version already upgraded.

An older Postgres copy that runs `PostgresEventStore.InitializeSchemaAsync`
drops `append_to_stream` and creates that function again from its own version.

An older copy can append events and write no outbox rows. The store does not
report that.

Postgres projection setup replaces `save_projection_flush` with the function
from the version that is running. An older copy puts its own function back.
The lease table `projection_runner_leases` is created by that same setup.
`PostgresProjectionRunnerLock` has no setup method of its own.

## Order

1. Upgrade the schema with the new version. Run the setup calls from that
   version. Leave `EnableOutbox` false on every copy that is still running.
2. Make sure no older copy can start. A restart of an older copy runs that
   copy's schema setup.
3. Turn on `EnableOutbox`, and any other new feature that needs the new
   schema, only after that.

On a new database, run the new version's event store setup before an older
event store runs. The 0.7.0-alpha.1 event store cannot initialize a schema
that the new inbox created first.

## Registration and startup

`UsePostgres` and `UseSqlServer` register the store for the bounded context.
Table creation stays in the setup calls below. `WithSnapshots` registers
snapshot storage. The event store setup creates the snapshot tables.

`AddPostgresProjectionStores`, `AddSqlProjectionStores`,
`AddPostgresInboxStore`, and `AddSqlInboxStore` register their stores. The
matching initialize call creates the tables.

`LawnDart.AspNetCore` maps web request commands. Schema setup stays in the deploy
step. Startup has no switch for schema setup, because the host does not run
it.

These calls read a format stamp and then write the objects from the version
that is running: `PostgresEventStore.InitializeSchemaAsync`,
`PostgresOutboxWriter.InitializeSchemaAsync`,
`SqlServerOutboxWriter.InitializeSchemaAsync`,
`PostgresInboxStore.InitializeSchemaAsync`, and
`SqlServerInboxStore.InitializeSchemaAsync`.
`SqlServerEventStore.InitializeSchemaAsync` reads the `schema_info` stamp and the
table layout under one lock, in one transaction, and writes the stamp last. A stamp
with another format, a format 7 stamp with another layout, and store tables
with no stamp all stop that call, and the schema is left as it was. When `SchemaName` is
not set and the old `dbo` schema holds a store, the call stops too and says to set `SchemaName`.

Postgres projection setup has no format stamp. It creates objects that are
missing and replaces `save_projection_flush`. SQL Server projection setup
stamps `schema_info` with component `projections` at format 7. An earlier
layout throws `IncompatibleProjectionSchemaException` and changes nothing.

## Calls

### Postgres event store

Package: `LawnDart.EventSourcing.Postgres`.

| Call | What it writes |
|---|---|
| `PostgresEventStore.InitializeSchemaAsync` | Schema, the tenants table, the tags table, events, streams, event and stream tags, the first position ranges and two empty ones ahead, `append_to_stream`, `ensure_event_partitions`, snapshot tables, and the outbox table |
| `PostgresOutboxWriter.InitializeSchemaAsync` | Outbox table |
| `PostgresSnapshotStore.InitializeSchemaAsync` | `event_snapshots` and `dcb_snapshots` |

The event store call also creates the snapshot tables and the outbox table.
Call the snapshot store or the outbox writer when that object is set up on
its own.

`MigrationConnectionString` is the connection that changes the schema. When
it is unset, `ConnectionString` does that work.

### SQL Server event store

Package: `LawnDart.EventSourcing.SqlServer`.

| Call | What it writes |
|---|---|
| `SqlServerEventStore.InitializeSchemaAsync` | Schema, events, streams, tags, `ix_event_tags_type`, the position partition function and scheme when ranges are on, `ensure_event_partitions`, snapshot tables, and the outbox table |
| `SqlServerOutboxWriter.InitializeSchemaAsync` | Outbox table |
| `SqlServerSnapshotStore.InitializeSchemaAsync` | `event_snapshots` and `dcb_snapshots` |

Schema format stays 7. `tags` stores each tag text once per tenant with a bigint `tag_id`. `event_tags` and `stream_tags` store that id. `ix_event_tags_type` is on (`tag_id`, `event_type_id`, `global_position`). With position ranges on, `events` and `event_tags` share one `RANGE RIGHT` partition function. A row past the last boundary lands in the last range, so an append does not fail for a missing range. The function and scheme names include the schema and the events table because those objects belong to the database. Row compression is on `events`, `event_tags`, and `stream_tags` unless the matching option is false. A 0.7.0-alpha.8 store normally sits in `dbo`. With `SchemaName` unset, `InitializeSchemaAsync` creates schema `lawndart` when it is missing, then throws `InvalidOperationException` before the format check. That schema create is outside the transaction, so an empty `lawndart` schema can remain. The store tables are not changed. With `SchemaName` set to `"dbo"`, format 6 throws `IncompatibleEventStoreSchemaException`. That check rolls back. The store tables are not changed. Recreate the database.

The event store call also creates the snapshot tables and the outbox table.
The outbox writer can run before or after that call. Both use the setup
connection (`MigrationConnectionString`). When it is unset, `ConnectionString`
does that work. The outbox stamp is a `schema_info` row, component `outbox`,
format 7. The app login needs `SELECT`, `INSERT`, `UPDATE`, and `DELETE` on
the outbox, and `EXECUTE` on `ensure_event_partitions`. Setup grants the
procedure to `PUBLIC`.

### Inbox

| Call | Package |
|---|---|
| `PostgresInboxStore.InitializeSchemaAsync`, `InitializePostgresInboxStoreAsync` | `LawnDart.Messaging.Postgres` |
| `SqlServerInboxStore.InitializeSchemaAsync`, `InitializeSqlInboxStoreAsync` | `LawnDart.Messaging.SqlServer` |

On Postgres, `MigrationConnectionString` creates the table when it is set.
On SQL Server the stamp is a `schema_info` row, component `inbox`, format 7.
The table name defaults to `inbox`. `schema_info` is created only when it is
missing, so the inbox and the event store can be initialized in either order
in the same schema. An earlier stamp throws `IncompatibleInboxSchemaException`.
Recreate the inbox table.

### Views, checkpoints, and the projection lock

| Call | Package |
|---|---|
| `InitializePostgresProjectionStoresAsync`, `PostgresProjectionStore.InitializeSchemaAsync`, `PostgresViewStore.InitializeSchemaAsync`, `PostgresCheckpointStore.InitializeSchemaAsync` | `LawnDart.Projections.Lightweight.Postgres` |
| `InitializeSqlProjectionStoresAsync`, `SqlViewStore.InitializeSchemaAsync`, `SqlCheckpointStore.InitializeSchemaAsync` | `LawnDart.Projections.Lightweight.SqlServer` |

On Postgres, the view call and the checkpoint call each create
`projection_views`, `projection_checkpoints`, `projection_runner_leases`, and
`save_projection_flush`. On SQL Server, either call creates `projection_views`,
`projection_checkpoints`, and a `schema_info` row for component `projections`
at format 7. `schema_info` is created only when it is missing, so the event
store, the outbox, the inbox, and the projection stores can be initialized in
any order in the same schema. An earlier layout, including `ProjectionViews`
or `ProjectionCheckpoints` with no format 7 stamp, throws
`IncompatibleProjectionSchemaException` and changes nothing. Recreate the
projection tables. Views rebuild from the event log. The default schema is
`lawndart` for the default context and the context name otherwise. Pass
`schemaName: "dbo"` to keep `dbo`.

`IOutboxWriter.InitializeSchemaAsync` is the shared outbox call.
`InMemoryOutboxWriter.InitializeSchemaAsync` completes without a database.

### Earlier SQL Server layout

Each SQL Server component refuses a database it cannot open. The store tables are not changed. With `SchemaName` unset on the event store, an empty `lawndart` schema can remain. Columns are in [SQL Server tables](SQL_SERVER_TABLES.md#earlier-layout).

| Component | Exception | What to do |
|---|---|---|
| Event store | `IncompatibleEventStoreSchemaException` | Drop and recreate the store tables. Back up first. |
| Event store, position ranges or row compression only | `InvalidOperationException` | Keep the rows and follow [Position ranges](POSITION_RANGES.md#changing-the-layout-of-an-existing-store), or recreate the database. |
| Outbox | `IncompatibleOutboxSchemaException` | Recreate the outbox table. |
| Inbox | `IncompatibleInboxSchemaException` | Recreate the inbox table. |
| Projections | `IncompatibleProjectionSchemaException` | Recreate the projection tables. Views rebuild from the event log. |

Snapshot setup creates `dcb_snapshots` and `event_snapshots` when those names are missing. An existing snapshot table is left as it is. There is no snapshot format exception.

## Deploy command

This program is the deploy step. It is not the app. It uses the Postgres
types. The SQL Server command is the same shape: `SqlServerEventStore`,
`SqlServerOutboxWriter`, `InitializeSqlProjectionStoresAsync`, and
`InitializeSqlInboxStoreAsync`.

```csharp
using LawnDart.EventSourcing.Postgres;
using LawnDart.EventSourcing.Postgres.EventStore;
using LawnDart.EventSourcing.Postgres.Outbox;
using LawnDart.Messaging;
using LawnDart.Messaging.Postgres;
using LawnDart.Projections.Lightweight.Postgres;
using Microsoft.Extensions.Options;

var storeOptions = new PostgresEventStoreOptions
{
    ConnectionString = appConnectionString,
    MigrationConnectionString = adminConnectionString
};

var store = new PostgresEventStore(appConnectionString, options: storeOptions);
await store.InitializeSchemaAsync();

var outbox = new PostgresOutboxWriter(
    appConnectionString,
    schemaName: storeOptions.SchemaName,
    migrationConnectionString: adminConnectionString);
await outbox.InitializeSchemaAsync();

var projectionOptions = new PostgresProjectionStoreOptions
{
    ConnectionString = appConnectionString,
    MigrationConnectionString = adminConnectionString,
    SchemaName = storeOptions.SchemaName
};
var views = new PostgresViewStore(projectionOptions);
var checkpoints = new PostgresCheckpointStore(projectionOptions, views);
await new PostgresProjectionStore(views, checkpoints).InitializeSchemaAsync();

var inbox = new PostgresInboxStore(
    Options.Create(new PostgresInboxStoreOptions
    {
        ConnectionString = appConnectionString,
        MigrationConnectionString = adminConnectionString,
        SchemaName = storeOptions.SchemaName
    }),
    Options.Create(new MessagingOptions()));
await inbox.InitializeSchemaAsync();
```

A host that already called `AddPostgresProjectionStores` and
`AddPostgresInboxStore` can call `InitializePostgresProjectionStoresAsync`
and `InitializePostgresInboxStoreAsync` on that provider instead of
constructing those stores.

## Startup check

`VerifySchemaAsync` reads the format stamp and the tables, functions, and
triggers this version writes. It does not create, replace, or alter them.
Call it when the process starts. `ThrowIfMismatch` throws
`SchemaMismatchException` when the result does not match.

Postgres setup writes a marker such as `LawnDart:append_to_stream:7` into
`append_to_stream`, `LawnDart:ensure_event_partitions:1` into
`ensure_event_partitions`, and `LawnDart:save_projection_flush:1` into
`save_projection_flush`. The check compares the whole function body with the
body this version writes, and it reads the marker version as an exact number.
Version 1 does not match version 2 or version 10. A body that keeps the marker
and changes anything else does not match. The schema contains that one
function. An extra overload does not match. That includes a function an older
copy put back. The missing list names that function with ` body` after the name.

`InMemoryOutboxWriter.VerifySchemaAsync` returns a match. That writer has no
database. `IOutboxWriter` includes the same method.

### Postgres

| Call | What it reads |
|---|---|
| `PostgresEventStore.VerifySchemaAsync`, `VerifyPostgresEventStoreAsync` | Events stamp and position range settings, tables including `tenants` and `tags`, the range that holds the newest position and that it is attached, keys and indexes, `ix_streams_stream_id`, the position sequence, `append_to_stream`, and `ensure_event_partitions`. A stamp other than 7, including format 1 from 0.7.0-alpha.8, does not match. `InitializeSchemaAsync` throws `IncompatibleEventStoreSchemaException` and asks you to recreate the database. |
| `PostgresOutboxWriter.VerifySchemaAsync` | Outbox stamp 7 in `schema_info`, the outbox table, `ix_outbox_pending`, and `ix_outbox_sent` |
| `PostgresSnapshotStore.VerifySchemaAsync` | `event_snapshots` and `dcb_snapshots` |
| `PostgresViewStore.VerifySchemaAsync`, `PostgresCheckpointStore.VerifySchemaAsync`, `PostgresProjectionStore.VerifySchemaAsync`, `VerifyPostgresProjectionStoresAsync` | Projection tables and `save_projection_flush` |
| `PostgresInboxStore.VerifySchemaAsync`, `VerifyPostgresInboxStoreAsync` | Inbox stamp, the inbox table, and `ix_inbox_processed_at` |

The event store, the outbox writer, the snapshot store, the projection stores,
and the inbox use `ConnectionString`. They do not use
`MigrationConnectionString`.

The app login that appends needs `USAGE` on the schema, `SELECT`, `INSERT`,
`UPDATE` and `DELETE` on its tables, `USAGE` and `SELECT` on its sequences,
and `EXECUTE` on `append_to_stream`. Setup grants `EXECUTE` on
`ensure_event_partitions` to `PUBLIC`, so the app login needs no grant of its
own for it; schema `USAGE` still decides who can reach it. The function runs as
the setup owner, so the app login never needs to create tables. A login set up
by hand that lacks these grants can fail an append that needs a new position
range. See [Position ranges](POSITION_RANGES.md#grants-for-the-app-role).

A login that only reads needs `CONNECT` on the database, `USAGE` on the
schema, and `SELECT` on `schema_info`. The check also reads `pg_catalog`
(`pg_class`, `pg_proc`, `pg_trigger`, and `pg_type`). A normal login can read
that catalog. Snapshot and projection checks do not read `schema_info`. They
need `USAGE` on the schema.

### SQL Server

| Call | What it reads |
|---|---|
| `SqlServerEventStore.VerifySchemaAsync`, `VerifySqlServerEventStoreAsync` | The `schema_info` stamp, position range settings, the tables, the sequences, `pk_events`, `ix_events_stream`, `ix_events_type`, `ix_events_tenant` (shared tenancy), `ix_streams_aggregate_type`, `ix_streams_stream_id`, `ix_stream_tags_stream`, `ix_event_tags_type`, the partition function and scheme when ranges are on, aligned indexes, `ensure_event_partitions` and its marker, and row compression. It reports missing ranges through the one that holds the newest position, and when those newest rows still sit in the last range. When many ranges are missing it names the first ones and how many more. A missing function or scheme is reported as itself. A stamp other than 7, including format 6 from 0.7.0-alpha.8, does not match. `InitializeSchemaAsync` throws `IncompatibleEventStoreSchemaException` and asks you to recreate the database. |
| `SqlServerOutboxWriter.VerifySchemaAsync` | Outbox stamp 7 in `schema_info`, the outbox table, `ix_outbox_pending`, and `ix_outbox_sent`. `SqlServerEventStore.VerifySchemaAsync` checks the same outbox objects. |
| `SqlServerSnapshotStore.VerifySchemaAsync` | `event_snapshots` and `dcb_snapshots` |
| `SqlViewStore.VerifySchemaAsync`, `SqlCheckpointStore.VerifySchemaAsync`, `SqlProjectionStore.VerifySchemaAsync`, `VerifySqlProjectionStoresAsync` | Format 7 stamp in `schema_info` (component `projections`), `projection_views`, `projection_checkpoints`, `leader_epoch`, and `ix_projection_views_type_updated`. A stamp other than 7 asks you to recreate the projection tables. |
| `SqlServerInboxStore.VerifySchemaAsync`, `VerifySqlInboxStoreAsync` | Inbox stamp 7 in `schema_info` (component `inbox`), the inbox table, and `ix_inbox_processed_at`. A stamp other than 7 asks you to recreate the inbox table. |

A login that only reads needs a database user. Grant `VIEW DEFINITION` on
the schema to that user. That grant shows the objects. The SQL Server event
store, the outbox, the inbox, and the projection stores keep their format stamps in `schema_info`, so that user needs
`SELECT` on that table. Without the schema grant, the check throws and
says the login lacks permission to read the schema definition. When the
schema is not there, the message says the schema does not exist, or the
login cannot read its definition.

## App startup

After no older copy can start, the app turns `EnableOutbox` on. It does not
call a setup method. It calls the check.

```csharp
using LawnDart;
using LawnDart.EventSourcing.Postgres;
using LawnDart.EventStore;
using LawnDart.Messaging.Postgres;
using LawnDart.Projections.Lightweight.Postgres;

services.AddLawnDart(o => o.Tenancy = Tenancy.Single);
services.AddPostgresProjectionStores("default", appConnectionString);
services.AddPostgresInboxStore(appConnectionString);
services.AddBoundedContext("default")
    .WithEventTypes<CounterCreated>()
    .PublishEvents(events => events.Publish<CounterCreated>())
    .UsePostgres(o =>
    {
        o.ConnectionString = appConnectionString;
        o.Tenancy = Tenancy.Single;
        o.EnableOutbox = true;
    });

[EventTypeName("counter-created")]
public sealed record CounterCreated(Guid Id, DateTime Timestamp, Guid CounterId) : IEvent;
```

`Publish<CounterCreated>()` sends that event as stored. Use `Publish<T>()`
when the event already lives in a contracts project. `Translate` is the
normal case. There is no publish-everything option. See
[Outbox](OUTBOX_PATTERN.md).

`UseSqlServer` is the same registration for SQL Server. It does not call
`InitializeSchemaAsync`. `UseInMemory` takes the same `EnableOutbox` flag.

After the host is built, read the schema through the registered stores.
`provider` is that built service provider.

```csharp
using LawnDart.EventSourcing.Postgres.EventStore;
using LawnDart.EventSourcing.Postgres.Outbox;
using LawnDart.Messaging.Postgres;
using LawnDart.Outbox;
using LawnDart.Projections.Lightweight.Postgres;
using Microsoft.Extensions.DependencyInjection;

(await provider.VerifyPostgresEventStoreAsync("default")).ThrowIfMismatch();

var outbox = (PostgresOutboxWriter)provider.GetRequiredKeyedService<IOutboxWriter>("default");
(await outbox.VerifySchemaAsync()).ThrowIfMismatch();

(await provider.VerifyPostgresProjectionStoresAsync("default")).ThrowIfMismatch();
(await provider.VerifyPostgresInboxStoreAsync()).ThrowIfMismatch();
```

`VerifySqlServerEventStoreAsync` is the same call for a SQL Server context.
It uses the options registered for that context. The other SQL Server calls
are `SqlServerOutboxWriter.VerifySchemaAsync`, `VerifySqlProjectionStoresAsync`,
and `VerifySqlInboxStoreAsync`.

## Related

- [Postgres hosting](POSTGRES_HOSTING.md)
- [Outbox](OUTBOX_PATTERN.md)
- [Postgres event store](packages/eventsourcing-postgres.md)
- [SQL Server event store](packages/eventsourcing-sqlserver.md)
- [Postgres inbox](packages/messaging-postgres.md)
- [SQL Server inbox](packages/messaging-sqlserver.md)
- [Postgres projections](packages/projections-lightweight-postgres.md)
- [SQL Server projections](packages/projections-lightweight-sqlserver.md)
