# LawnDart.Messaging.SqlServer

SQL Server `IInboxStore`. Reactor and event-processor deduplication survives
a process restart and is shared by every instance that uses the same table.

Pair it with the in-process transport (`LawnDart.Messaging.InMemory`),
RabbitMQ (`AddRabbitMqTransport`), or Azure Service Bus
(`AddAzureServiceBusTransport`). This package replaces the inbox. The
transport you registered stays.

SQL Server 2019 or later. CI runs the SQL Server tests on SQL Server 2019 (the oldest supported release) and on the current release. Set `LAWNDART_MSSQL_IMAGE` to point the tests at another image.

## Registration

```csharp
services.AddInMemoryMessaging();
services.AddSqlInboxStore(connectionString);
```

`AddSqlInboxStore` replaces the inbox, whether you call it before or after
the transport registration. The snippet above uses the in-process transport.
`AddRabbitMqTransport` and `AddAzureServiceBusTransport` keep their transport
the same way.

Create the table from a deploy or admin step, once per deploy. Normal app
startup does not run it. See
[Schema initialization](../SCHEMA_INITIALIZATION.md).

`provider` is the built service provider in your deploy step.

```csharp
await provider.InitializeSqlInboxStoreAsync();
```

At startup, call `VerifySqlInboxStoreAsync`. It reads the stamp and the
table. It does not create or change them.

## Table

The table name defaults to `inbox`. `id` is `BIGINT IDENTITY` and the clustered
primary key. `message_id` is `NVARCHAR(256)` with a unique nonclustered index.
`processed_at` and `claimed_at` are `DATETIMEOFFSET(7)`. A nonclustered index
on `processed_at` covers purge by time.

`IsProcessedAsync` returns true only when `processed_at` is inside
`MessagingOptions.InboxDeduplicationWindow` (default 24 hours).
`TryClaimAsync` holds the key for `InboxClaimLease` (default 30 seconds).
`TimeSpan.Zero` lets the next caller claim it at once. A failed handler
releases the claim. A custom `IInboxStore` implements both
`TryClaimAsync` and `ReleaseClaimAsync`. See
[Custom inbox](messaging.md#custom-inbox). `MarkProcessedAsync` is
idempotent. `PurgeExpiredAsync` deletes rows older than the deduplication
window in batches of 1000 and returns the count. A row another session has
locked stays until a later call. A claimed row (`processed_at` is null) stays.

Hosted reactors store `reactor:{hash}:{message id}`. Hosted processors
store `processor:{hash}:{message id}`. `hash` is 32 hexadecimal characters
from SHA-256 of the consumer type's full name, so a long or generic name
stays inside the column. Two consumers of one message each keep their own
row. The key must be 256 characters or fewer. A message id that would push
the key over that limit is stored as a hash of the same length.

The format stamp is a `schema_info` row, component `inbox`, format 7.
`InitializeSqlInboxStoreAsync` creates that row with the table. An earlier
stamp, including the extended property `LawnDart_InboxSchemaFormat`, throws
`IncompatibleInboxSchemaException`. Recreate the inbox table. The events and
outbox stamps are on
[Upgrading](eventsourcing-sqlserver.md#upgrading-from-an-earlier-release).

The schema defaults to `lawndart` for the default context and the context
name otherwise, the same rule as the event store. Set `ContextName` or
`SchemaName` on the options to choose. Pass a configure delegate to
`AddSqlInboxStore` to change the schema or the table name.

## Related

- [Package map](README.md)
- [Schema initialization](../SCHEMA_INITIALIZATION.md)
- [Messaging](messaging.md)
- [InMemory messaging](messaging-inmemory.md)
- [RabbitMQ](messaging-rabbitmq.md)
- [Azure Service Bus](messaging-azureservicebus.md)
- [Outbox](../OUTBOX_PATTERN.md)
- [Upgrading](eventsourcing-sqlserver.md#upgrading-from-an-earlier-release)
- [EDA patterns](../EDA-Patterns.md)
