---
name: lawndart-tenancy
description: Choose Tenancy.Single or Tenancy.Shared, scope queries with ForTenant or ForAllTenants, and pass a tenant id on every shared write. Use when a host serves one tenant or many tenants in one store.
---

# Tenancy

`Tenancy` is on `LawnDartOptions` and on each store's options. `UseInMemory`, `UseSqlServer`, and `UsePostgres` copy `Tenancy`, `SingleTenantId`, and `ValidateNames` from `LawnDartOptions` before the store callback runs.

| Mode | When |
|---|---|
| `Tenancy.Single` | One tenant in the store. `SingleTenantId` null allows `{type}:{id}` and rejects a tenant prefix. A set `SingleTenantId` allows only that tenant's `{tenant}:{type}:{id}`. |
| `Tenancy.Shared` | Many tenants in the same tables. This is the default. Every append needs a tenant id on the stream. A query needs `ForTenant` or `ForAllTenants`. |
| `Tenancy.Isolated` | Refused at startup with `NotSupportedException`. |

`SingleTenantId` is only valid when `Tenancy` is `Tenancy.Single`.

`RequireTenantId` is obsolete. `true` mapped to `Tenancy.Shared`. `false` mapped to `Tenancy.Single`. Do not set it.

Stream ids are `StreamId.For(type, id)`, `StreamId.For(tenantId, type, id)`, `StreamId.Dcb(tenantId)`, or `StreamId.Parse(text)`. There is no implicit conversion from `string`. See `docs/STREAM_IDS.md`.

Tenant ids are case sensitive on SQL Server. `Acme` and `acme` are two tenants.

## Queries

`Query.All().ForTenant(tenantId)` reads one tenant. `Query.FromItems(...).ForTenant(tenantId)` does the same for a tag or type query. `Query.ForAllTenants()` and `Query.ForAllTenants(items)` read every tenant. A query that sets both a tenant and all-tenants is rejected. In `Tenancy.Shared`, a query with neither is rejected on reads, max position, subscriptions, and append conditions.

`DcbRepository` scopes a decision query to the active tenant (or `SingleTenantId`) and sets `EventMetadata.TenantId`.

## Reference hosts

The Library sample hosts pass `Tenancy.Single`. Excerpt from `samples/Library.Host/LibraryHost.cs` (`AddInMemoryLibrary`):

```csharp
services.AddLawnDart(o => o.Tenancy = Tenancy.Single);
```

Shared tenancy is `AddSharedTenancyLibrary`. Excerpt from `samples/Library.Host/LibraryHost.cs`:

```csharp
services.AddLawnDart(o => o.Tenancy = Tenancy.Shared);
var ctx = services.AddBoundedContext("default");
ctx.UseInMemory();
ctx.WithEventTypes<BookAdded>();
```

Excerpt from `samples/Library.Domain.Tests/LibraryBookTests.cs` (`shared_tenancy_appends_for_a_tenant_and_reads_with_for_tenant`):

```csharp
var services = new ServiceCollection();
LibraryHost.AddSharedTenancyLibrary(services);
await using var provider = services.BuildServiceProvider();
var store = provider.GetRequiredService<IEventStore>();
var bookId = Guid.NewGuid();
await store.AppendAsync(
    StreamId.For("acme", "Book", bookId.ToString()),
    [new BookAdded(Guid.CreateVersion7(), DateTime.UtcNow, bookId, "Shared", "ISBN-1")],
    metadata: new EventMetadata { TenantId = "acme" });
var read = await store.ReadByQueryAsync(Query.All().ForTenant("acme"));
```

The stream id carries the tenant. Metadata tenant, when set, must match it.

## HTTP and providers

`LawnDart.AspNetCore` reads `X-Tenant-Id`. A missing header leaves the tenant unset. An invalid value returns 400. See [`lawndart-aspnet-hosting`](../lawndart-aspnet-hosting/SKILL.md).

`AddLawnDart` registers `AmbientTenantContextProvider` unless you replace `ITenantContextProvider`. `FixedTenantContextProvider` always returns one tenant id. `AmbientTenantContextProvider.SetTenant` sets the id for the current async flow.

See `docs/TENANCY.md`, `docs/METADATA.md`, and `docs/TAGGING.md`.
