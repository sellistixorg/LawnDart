---
name: lawndart-event-store
description: Choose and register a LawnDart event store. UseInMemory for zero infra; UseSqlServer for durable SQL. Use when picking or swapping the event-store backend.
---

# Event store

v1 backends: **InMemory** and **SQL Server**. Both persist recorded frames
(`IEventLog`: `AppendEvent` in, `RecordedEvent` out). Application code uses
the typed session (`IEventStore`). InMemory serializes on append. It is
not an object heap. `IEventSerializer` reads and writes `ReadOnlyMemory<byte>`
(UTF-8 JSON by default). Third-party stores implement the log, not the session.

`WithEventTypes` is required. Frames store a `CodecId`, not a MIME string.
SQL uses one `EventData` (`VARBINARY`) column. Pre-1.0 schema changes are
a wipe: drop and recreate event and outbox tables. There is no in-place
migration.

SQL does not create tables on first append. Call
`SqlServerEventStore.InitializeSchemaAsync` from a deploy or admin step,
once per deploy, before the first command. Normal app startup does not call it.
See `docs/SCHEMA_INITIALIZATION.md` and `lawndart-host-setup`.

Additive JSON rolls freely. A breaking payload change is expand-contract.
Register hops with `WithUpcasters` after `WithEventTypes`. See
`docs/EVENT_SCHEMA_VERSIONING.md`.

Excerpt from `samples/Library.Host/LibraryHost.cs` (`AddInMemoryLibrary`):

```csharp
var ctx = services.AddBoundedContext("default");
ctx.UseInMemory();
ctx.WithEventTypes<BookAdded>();
```

When `EnableOutbox` is true, call `PublishEvents` after `WithEventTypes`.
The outbox row is addressed by position. The event id is the message id and is not unique.
An event leaves the context only when it is declared. `Translate<TInternal, TPublic>`
is the normal case: the stored event stays internal, and the outbox row is a
separate integration event. Return null to publish nothing for that event.
`Publish<T>()` sends the event as stored. Use it when that event already lives
in a contracts project. There is no publish-everything option.

`UseInMemory`, `UseSqlServer`, and `UsePostgres` take the same `EnableOutbox`
flag. The store fails to open when the outbox is on and nothing is declared.
The message names the context and lists its event types.
`AddMessageTransportOutboxPublisher()` with no types reads `PublishedEventCatalog`.

```csharp
ctx.WithEventTypes<BookAdded>();
ctx.PublishEvents(events => events.Translate<BookBorrowed, BookBorrowedNotice>(
    (borrowed, publication) => new BookBorrowedNotice(
        publication.SourceEventId,
        borrowed.Timestamp,
        borrowed.BookId,
        borrowed.MemberName)));
```

`BookBorrowedNotice` is the integration event. Give it `[EventTypeName]`.
`WithUpcasters<TMarker>()` inside `PublishEvents` reads an outbox row written
with an older version of that notice.

The Library SQL host calls `Publish<BookBorrowed>()` because
`LoanNoticeReactor` consumes `BookBorrowed`. Prefer `Translate` when the
stored event should stay internal.

Excerpt from `samples/Library.Host/LibraryHost.cs` (`AddSqlLibrary`):

```csharp
services.AddInMemoryMessaging();
services.AddSqlInboxStore(connectionString);
services.AddMessageTransportOutboxPublisher();
services.AddReactor<LoanNoticeReactor, BookBorrowed>();
// using LawnDart.Projections.Lightweight.SqlServer;
services.AddSqlProjectionStores("default", connectionString);
var ctx = services.AddBoundedContext("default");
ctx.UseSqlServer(o =>
{
    o.ConnectionString = connectionString;
    o.RequireTenantId = false;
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

Call `InitializeSqlLibraryAsync` from a deploy or admin step before the first
command. It creates the event-store, outbox, projection, and inbox tables.
Normal app startup does not call it. See `docs/SCHEMA_INITIALIZATION.md`.

The SQL excerpt publishes on the in-process transport.
A RabbitMQ host calls `AddRabbitMqTransport`.
An Azure Service Bus host calls `AddAzureServiceBusTransport`.
An Amazon SQS host calls `AddAwsSqsTransport`.
`AddMessageTransportOutboxPublisher` uses the registered `IMessageTransport`.
See `docs/MESSAGE_TRANSPORTS.md` and `docs/OUTBOX_PATTERN.md`.

Align `RequireTenantId` on `AddLawnDart` and `SqlServerEventStoreOptions`.

See `docs/BACKEND_SELECTION.md`.
