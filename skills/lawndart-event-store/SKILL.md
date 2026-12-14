---
name: lawndart-event-store
description: Choose and register a LawnDart event store. UseInMemory, UseSqlServer, or UsePostgres. Use when picking or swapping the event-store backend.
---

# Event store

Three stores: **InMemory**, **SQL Server**, and **Postgres**. All three persist recorded frames
(`IEventLog`: `AppendEvent` in, `RecordedEvent` out). Application code uses
the typed session (`IEventStore`). InMemory serializes on append. It is
not an object heap. `IEventSerializer` reads and writes `ReadOnlyMemory<byte>`
(UTF-8 JSON by default). Third-party stores implement the log, not the session.

`WithEventTypes` is required. Frames store a `CodecId`, not a MIME string.
SQL Server and Postgres store the payload in `payload`, with `event_type_id`, `tenant_key`, `stream_key`, `recorded_at`, and tag ids. See [docs/packages/eventsourcing-sqlserver.md](../../docs/packages/eventsourcing-sqlserver.md) and [docs/packages/eventsourcing-postgres.md](../../docs/packages/eventsourcing-postgres.md).
Pre-1.0 schema changes are a wipe: drop and recreate event and outbox tables. There is no in-place migration.

Schema initialization for both databases is in [`lawndart-schema-setup`](../lawndart-schema-setup/SKILL.md). The running app does not create tables.

Additive JSON rolls freely. A breaking payload change is expand-contract.
Register hops with `WithUpcasters` after `WithEventTypes`. See
`docs/EVENT_SCHEMA_VERSIONING.md`.

`UseInMemory`, `UseSqlServer`, and `UsePostgres` copy `Tenancy`, `SingleTenantId`, and `ValidateNames` from `LawnDartOptions` before the store callback runs. The callback can still set them. The default is `Tenancy.Shared`, which requires a tenant id on every write. See [`lawndart-tenancy`](../lawndart-tenancy/SKILL.md).

On Postgres, an unconditional append retried after a lost reply can be saved twice. Use an expected version or a condition. Event ids are not unique on SQL Server or Postgres. A repeated id is two rows.

Excerpt from `samples/Library.Host/LibraryHost.cs` (`AddInMemoryLibrary`):

```csharp
var ctx = services.AddBoundedContext("default");
ctx.UseInMemory();
ctx.WithEventTypes<BookAdded>();
```

When `EnableOutbox` is true, call `PublishEvents` after `WithEventTypes`.
The outbox row is addressed by position (`long` sequence position). The event id is the message id and is not unique.
An event leaves the context only when it is declared. `Translate<TInternal, TPublic>`
is the normal case: the stored event stays internal, and the outbox row is a
separate integration event. Return null to publish nothing for that event.
`Publish<T>()` sends the event as stored. Use it when that event already lives
in a contracts project. There is no publish-everything option.

`UseInMemory`, `UseSqlServer`, and `UsePostgres` take the same `EnableOutbox`
flag. The store fails to open when the outbox is on and nothing is declared.
The message names the context and lists its event types.
`AddMessageTransportOutboxPublisher()` with no types reads `PublishedEventCatalog`.
A context supports up to 64 publishers. `OutboxMessage.PublishedTo` stores one bit per publisher.
`OutboxSentRetention` defaults to 7 days. The processor follows `HostOptions.BackgroundServiceExceptionBehavior`.
See `docs/OUTBOX_PATTERN.md`.

`BookBorrowedNotice` is the integration event. Excerpt from `samples/Library.Domain/Events.cs`:

```csharp
[EventTypeName("book-borrowed-notice")]
public sealed record BookBorrowedNotice(
    Guid Id,
    DateTime Timestamp,
    Guid BookId,
    string MemberName) : IEvent;
```

Excerpt from `samples/Library.Host/LibraryHost.cs` (`AddSqlLibraryWithTranslatedNotice`):

```csharp
ctx.WithEventTypes<BookAdded>();
ctx.PublishEvents(events => events.Translate<BookBorrowed, BookBorrowedNotice>(
    (borrowed, publication) => new BookBorrowedNotice(
        publication.SourceEventId,
        borrowed.Timestamp,
        borrowed.BookId,
        borrowed.MemberName)));
```

`WithUpcasters<TMarker>()` inside `PublishEvents` reads an outbox row written
with an older version of that notice.

The library slices do not include `BookBorrowedNotice`. The Library SQL host calls `Publish<BookBorrowed>()` because
`LoanNoticeReactor` consumes `BookBorrowed`. Prefer `Translate` when the
stored event should stay internal. `AddSqlLibraryWithTranslatedNotice` is that alternate. It is not the slice.

Excerpt from `samples/Library.Host/LibraryHost.cs` (`AddSqlLibrary`):

```csharp
services.AddInMemoryMessaging();
services.AddSqlInboxStore(connectionString);
services.AddMessageTransportOutboxPublisher();
services.AddReactor<LoanNoticeReactor, BookBorrowed>();
services.AddSqlProjectionStores("default", connectionString);
var ctx = services.AddBoundedContext("default");
ctx.UseSqlServer(o =>
{
    o.ConnectionString = connectionString;
    o.Tenancy = Tenancy.Single;
    o.EnableOutbox = true;
});
ctx.WithCommandHandlers<BorrowBookHandler>();
ctx.WithEventTypes<BookAdded>();
ctx.PublishEvents(events => events.Publish<BookBorrowed>());
ctx.WithProjections(
    [typeof(LibraryCatalogProjection).Assembly],
    opts =>
    {
        opts.PollInterval = TimeSpan.FromMilliseconds(200);
        opts.CheckpointInterval = 100;
    });
```

`Tenancy` is in namespace `LawnDart`. Add `using LawnDart.Projections.Lightweight.SqlServer` for `AddSqlProjectionStores`. That using is on `samples/Library.Host/LibraryHost.cs`.

Excerpt from `samples/Library.Host/LibraryHost.cs` (`AddPostgresLibrary`):

```csharp
services.AddInMemoryMessaging();
services.AddPostgresInboxStore(connectionString);
services.AddMessageTransportOutboxPublisher();
services.AddReactor<LoanNoticeReactor, BookBorrowed>();
services.AddPostgresProjectionStores("default", connectionString);
var ctx = services.AddBoundedContext("default");
ctx.UsePostgres(o =>
{
    o.ConnectionString = connectionString;
    o.Tenancy = Tenancy.Single;
    o.EnableOutbox = true;
});
ctx.WithCommandHandlers<BorrowBookHandler>();
ctx.WithEventTypes<BookAdded>();
ctx.PublishEvents(events => events.Publish<BookBorrowed>());
```

Call `InitializeSqlLibraryAsync` or `InitializePostgresLibraryAsync` from a deploy or admin step before the first command. See [`lawndart-schema-setup`](../lawndart-schema-setup/SKILL.md).

The SQL and Postgres excerpts publish on the in-process transport.
A RabbitMQ host calls `AddRabbitMqTransport`.
An Azure Service Bus host calls `AddAzureServiceBusTransport`.
An Amazon SQS host calls `AddAwsSqsTransport`.
`AddMessageTransportOutboxPublisher` uses the registered `IMessageTransport`.
See `docs/MESSAGE_TRANSPORTS.md` and `docs/OUTBOX_PATTERN.md`.

See `docs/BACKEND_SELECTION.md`.
