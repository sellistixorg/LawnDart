---
name: lawndart-reactions
description: Author LawnDart reactions. IReactor plus AddReactor on the in-process, RabbitMQ, Azure Service Bus, or Amazon SQS transport. Use when an event should emit follow-on commands.
---

# Reactions

`IReactor<TEvent>` turns an event into commands (broker transport).
`IDcbReactor` is the in-process tag/metadata twin. Register the broker
path with `AddReactor<TReactor, TEvent>()` and a transport:
`AddInMemoryMessaging()`, `AddRabbitMqTransport`,
`AddAzureServiceBusTransport`, or `AddAwsSqsTransport`.

`AddSqlInboxStore(connectionString)` replaces the in-memory inbox when
dedup must survive a restart. Call `InitializeSqlInboxStoreAsync` from a deploy or admin step, not at startup. The SQL Server inbox table defaults to `inbox`. Format 7 is stamped in `schema_info` with component `inbox`. An earlier stamp throws `IncompatibleInboxSchemaException`. `PurgeExpiredAsync` deletes expired rows.

Postgres uses `AddPostgresInboxStore` and `InitializePostgresInboxStoreAsync`. The Postgres inbox table layout will change in a later release. Recreate that table then. See [`lawndart-schema-setup`](../lawndart-schema-setup/SKILL.md).

The excerpt below uses the in-process transport. A RabbitMQ host calls
`AddRabbitMqTransport` from `LawnDart.Messaging.RabbitMQ`. An Azure Service Bus
host calls `AddAzureServiceBusTransport` from `LawnDart.Messaging.AzureServiceBus`.
An Amazon SQS host calls `AddAwsSqsTransport` from `LawnDart.Messaging.AwsSqs`.
The event passed to `AddReactor` must declare `[EventTypeName]`.
The host fails at startup when the attribute is missing.

When the host turns the outbox on, that reactor event is the integration
event the context declared. Call `PublishEvents` after `WithEventTypes`.
`Translate` is the normal case: the reactor handles the notice, not the
internal event. `Publish<T>()` sends an event that already lives in a
contracts project. There is no publish-everything option. The store fails
to open when the outbox is on and nothing is declared. A context supports up to 64 publishers. `OutboxSentRetention` defaults to 7 days. See
`docs/OUTBOX_PATTERN.md` and `lawndart-event-store`.

`IEventProcessor` (event to event) and `ITaskProcessor` (state to command)
are also hosted. See `docs/learning-path/06-reactions.md`.

Excerpt from `samples/Library.Domain/LoanNoticeReactor.cs`:

```csharp
public sealed class LoanNoticeReactor : IReactor<BookBorrowed>
{
    public Task<IEnumerable<ICommand>> ReactAsync(
        BookBorrowed @event,
        MessageContext context,
        CancellationToken cancellationToken = default)
        => Task.FromResult<IEnumerable<ICommand>>(
            [new NotifyMemberCommand(Guid.NewGuid(), @event.BookId, @event.MemberName)]);
}
```

Excerpt from `samples/Library.Host/LibraryHost.cs` (`AddInMemoryLibrary`):

```csharp
services.AddInMemoryMessaging();
services.AddReactor<LoanNoticeReactor, BookBorrowed>();
```

Excerpt from `samples/Library.Host/LibraryHost.cs` (`AddPostgresLibrary`):

```csharp
services.AddPostgresInboxStore(connectionString);
```

Excerpt from `samples/Library.Host/LibraryHost.cs` (`InitializePostgresLibraryAsync`):

```csharp
await services.InitializePostgresInboxStoreAsync(cancellationToken).ConfigureAwait(false);
```
