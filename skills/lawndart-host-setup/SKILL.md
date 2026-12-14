---
name: lawndart-host-setup
description: Hub skill for wiring LawnDart in Program.cs. Packages, AddLawnDart, AddBoundedContext order, and which specialized skill to open next. Use when starting a new LawnDart host or choosing registration order.
---

# LawnDart host setup

Use this skill first when wiring a new application on LawnDart packages.

Tenancy rules are in [`lawndart-tenancy`](../lawndart-tenancy/SKILL.md). Schema initialization is in [`lawndart-schema-setup`](../lawndart-schema-setup/SKILL.md).

## Frozen surface

1. **App-facing dispatch** is `ICommandHandler<T>` (HTTP, jobs). Register with `WithCommandHandlers<TMarker>()`.
2. **Aggregates / DCB** declare closed `Handle(TCommand)`. `HandleCommandAsync` is persistence + authorization. Do not write the obsolete entity `HandleAsync<TCommand>` switch.
3. **Load:** aggregate `GetOrCreateAsync<T>(id)` when the stream is `{type}:{guid}` (or `{tenant}:{type}:{guid}`); `GetOrCreateAsync<T>(StreamId)` otherwise. Build the id with `StreamId.For`, `StreamId.Dcb`, or `StreamId.Parse`. DCB `GetOrCreateEntityAsync<T>(query)` then `Emit(event, tags)`.
4. **Projections:** `ProjectionBase<TView>` plus a scope attribute (`[SingleStreamProjection]`, `[GlobalProjection]`, `[DcbProjection]`, `[MultiStreamProjection]`). `[ProjectionEndpoint]` is optional GET mapping. Multi-stream handlers also implement `IMultiStreamEntityResolver`. Do not implement `IProjector<TState>`.
5. **Stores:** `UseInMemory` / `UseSqlServer` / `UsePostgres` on `AddBoundedContext(name)`. When `EnableOutbox` is true, call `PublishEvents` after `WithEventTypes`.

## Packages

| Package | Take it when |
|---|---|
| `LawnDart` | Always. Contracts and host core. |
| `LawnDart.EventSourcing` | Runtime and `UseInMemory()`. |
| `LawnDart.EventSourcing.SqlServer` | Durable SQL Server store (`UseSqlServer`). |
| `LawnDart.EventSourcing.Postgres` | Durable Postgres store (`UsePostgres`). |
| `LawnDart.EventSourcing.Testing` | Contract suite for a custom event store. |
| `LawnDart.Projections.Lightweight` | Read models. |
| `LawnDart.Projections.Lightweight.SqlServer` | SQL Server projection store (`AddSqlProjectionStores`): one `SqlProjectionStore` (view store, checkpoint store, and atomic flush) and `SqlProjectionRunnerLock`. |
| `LawnDart.Projections.Lightweight.Postgres` | Postgres projection store (`AddPostgresProjectionStores`). |
| `LawnDart.Messaging` | Reactors or task processors. |
| `LawnDart.Messaging.InMemory` | Choreography without a broker. |
| `LawnDart.Messaging.RabbitMQ` | A RabbitMQ broker (`AddRabbitMqTransport`). |
| `LawnDart.Messaging.AzureServiceBus` | An Azure Service Bus namespace (`AddAzureServiceBusTransport`). |
| `LawnDart.Messaging.AwsSqs` | Amazon SQS with SNS fan-out (`AddAwsSqsTransport`). |
| `LawnDart.Messaging.SqlServer` | SQL Server inbox (`AddSqlInboxStore`). |
| `LawnDart.Messaging.Postgres` | Postgres inbox (`AddPostgresInboxStore`). |
| `LawnDart.Messaging.Testing` | Contract suite for a custom transport. |
| `LawnDart.AspNetCore` | HTTP POST to a command. |
| `LawnDart.Authorization.AspNetCore` | HTTP claims on those commands. |
| `LawnDart.Testing` | Given / when / then against InMemory. |
| `LawnDart.Analyzers` | Optional `LDT001`, `LDT002`, and `LDT003` event-schema checks at `dotnet build`. |

Install with `dotnet add package <name> --prerelease`.

## Decision tree

1. **Tests only?** `lawndart-event-store`, then `UseInMemory()` on `"default"`, then `lawndart-testing`.
2. **Durable store?** `lawndart-event-store`, then `UseSqlServer()` or `UsePostgres()`. Call the matching `Initialize*Async` from a deploy or admin step, not on every app startup. See `lawndart-schema-setup`. SQL snapshots are opt-in (`WithSnapshots`).
3. **Tenancy?** `lawndart-tenancy`. The default is `Tenancy.Shared`.
4. **More than one domain store?** `lawndart-bounded-context`.
5. **Domain types?** `lawndart-domain-model`. DCB entity: the DCB section there.
6. **GWT proof?** `lawndart-testing`.
7. **Process / reaction?** `lawndart-reactions`.
8. **Read models?** `lawndart-lightweight-projections` after the store, then `lawndart-projection-authoring`.
9. **HTTP?** `lawndart-aspnet-hosting`.

Bounded context is not multi-tenancy. Multiple contexts are separate event stores. Tenant ids belong on stream ids and on queries. See `lawndart-tenancy`.

`WithUpcasters` follows `WithEventTypes` when a family has historical types. See `docs/EVENT_SCHEMA_VERSIONING.md`.

## Base registration

`Tenancy` is in namespace `LawnDart`. Excerpt from `samples/Library.Host/LibraryHost.cs` (`AddInMemoryLibrary`):

```csharp
using LawnDart;
```

```csharp
services.AddLawnDart(o => o.Tenancy = Tenancy.Single);
services.AddInMemoryMessaging();
services.AddReactor<LoanNoticeReactor, BookBorrowed>();
services.AddInMemoryProjectionStores("default");
var ctx = services.AddBoundedContext("default");
ctx.UseInMemory();
ctx.WithCommandHandlers<BorrowBookHandler>();
ctx.WithEventTypes<BookAdded>();
ctx.WithProjections(
    [typeof(LibraryCatalogProjection).Assembly],
    opts =>
    {
        opts.PollInterval = TimeSpan.FromMilliseconds(200);
        opts.CheckpointInterval = 100;
    });
```

Canonical demo input: `build-kit/library-slice.json`. DCB alternate: `build-kit/library-dcb-slice.json`. Academy is a runnable host, not the excerpt source.

## Outbox

Turn the outbox on only after `PublishEvents`. `Translate` is the normal case.
`Publish<T>()` sends an event that already lives in a contracts project.
There is no publish-everything option. The store fails to open when the outbox
is on and nothing is declared. The message lists that context's event types.
`UseInMemory` takes `EnableOutbox` and records those messages in the process.
SQL Server and Postgres write the row in the append transaction.
`AddMessageTransportOutboxPublisher()` with no types reads `PublishedEventCatalog`.
See `docs/OUTBOX_PATTERN.md` and `lawndart-event-store`.
