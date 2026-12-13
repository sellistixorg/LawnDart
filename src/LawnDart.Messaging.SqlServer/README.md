# LawnDart.Messaging.SqlServer

SQL Server inbox for `LawnDart.Messaging`. Reactor and event-processor
deduplication survives a restart and is shared by every instance on the
same table.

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
