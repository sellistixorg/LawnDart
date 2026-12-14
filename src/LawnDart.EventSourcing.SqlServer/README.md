# LawnDart.EventSourcing.SqlServer

SQL Server persistence provider for `LawnDart.EventSourcing`. InMemory remains
the zero-infra default.

SQL Server 2019 or later. CI runs the SQL Server tests on SQL Server 2019 (the oldest supported release) and on the current release. Set `LAWNDART_MSSQL_IMAGE` to point the tests at another image.

## What's included

- **`SqlServerEventStore`**: `IEventStore` + portable subscriptions
- **`SqlServerOutboxWriter`**: transactional outbox. The row identity is the position. Format 7 is stamped in `schema_info`. An older outbox table must be recreated.
- **`UseSqlServer(...)`** on `BoundedContextBuilder`
- **`SqlServerSnapshotStore`**: opt-in via `.WithSnapshots()`

## Installation

```bash
dotnet add package LawnDart.EventSourcing.SqlServer --prerelease
```

## Getting started

```csharp
services.AddLawnDart();
services.AddBoundedContext("default")
    .UseSqlServer(options =>
    {
        options.ConnectionString = "Server=.;Database=MyApp;Trusted_Connection=True;";
    });
```

Call `InitializeSchemaAsync` from a deploy or admin step. Normal app startup
calls `VerifySchemaAsync` instead. That call only reads. `EnableOutbox = true`
writes an outbox row for each event the context declares with `PublishEvents`.
`Translate` is the normal case. `Publish<T>()` sends an event that already
lives in a contracts project. There is no publish-everything option. See
[Schema initialization](https://github.com/sellistixorg/LawnDart/blob/main/docs/SCHEMA_INITIALIZATION.md)
and [Outbox](https://github.com/sellistixorg/LawnDart/blob/main/docs/OUTBOX_PATTERN.md).
