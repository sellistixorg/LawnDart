# LawnDart.Messaging.SqlServer

SQL Server inbox for `LawnDart.Messaging`. Reactor and event-processor
deduplication survives a restart and is shared by every instance on the
same table.

SQL Server 2019 or later. CI runs the SQL Server tests on SQL Server 2019 (the oldest supported release) and on the current release. Set `LAWNDART_MSSQL_IMAGE` to point the tests at another image.

## What this project provides

- `SqlServerInboxStore` (`IInboxStore`)
- `AddSqlInboxStore` and `InitializeSqlInboxStoreAsync`

Pair it with `LawnDart.Messaging.InMemory`, `LawnDart.Messaging.RabbitMQ`,
`LawnDart.Messaging.AzureServiceBus`, or `LawnDart.Messaging.AwsSqs`. This package replaces the inbox.
The transport you registered stays.

Call `InitializeSqlInboxStoreAsync` from a deploy or admin step. See
[Schema initialization](https://github.com/sellistixorg/LawnDart/blob/main/docs/SCHEMA_INITIALIZATION.md).

The table name defaults to `inbox`. Format 7 is stamped in `schema_info`.
An older inbox table must be recreated.
