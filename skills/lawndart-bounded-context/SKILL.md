---
name: lawndart-bounded-context
description: Register named LawnDart bounded contexts, keyed stores, and WithCommandHandlers. Use when one process hosts more than one event store.
---

# Bounded context

Each context calls `UseInMemory()` / `UseSqlServer(...)` / `UsePostgres(...)` and
`WithEventTypes`. A store-backed context without a catalog fails at warmup.
Register handlers with `WithCommandHandlers<TMarker>()` on that context.

The default schema is `lawndart` for the `default` context and the context name otherwise. Two contexts that resolve to one schema throw at registration. See [`lawndart-schema-setup`](../lawndart-schema-setup/SKILL.md).

Excerpt from `samples/Library.Host/LibraryHost.cs` (`AddTwoContexts`):

```csharp
var library = services.AddBoundedContext("library");
library.UseInMemory();
library.WithCommandHandlers<BorrowBookHandler>();
library.WithEventTypes<BookAdded>();

var other = services.AddBoundedContext("other");
other.UseInMemory();
other.WithEventTypes<BookAdded>();
```

Single-store apps use name `"default"`. The reference slice `context` is `library`, and the reference host still registers `"default"` because it is one store. Keyed `IEventStore` /
`IAggregateRepository` / `IDcbRepository` resolve with that name.
The `"default"` context also gets unkeyed aliases (store, repositories, and
handlers) so HTTP can resolve them without a hand-written bridge. Named
contexts stay keyed-only.

Do not treat contexts as tenants. Tenant ids belong on stream ids and on queries (`Query.All().ForTenant`, `Query.ForAllTenants`). HTTP reads `X-Tenant-Id`. See [`lawndart-tenancy`](../lawndart-tenancy/SKILL.md), `docs/STREAM_IDS.md`, and `docs/TAGGING.md`.
