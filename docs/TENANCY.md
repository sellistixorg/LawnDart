# Tenancy

`Tenancy` is how tenants share one bounded context's event store. It lives on `LawnDartOptions`. The default is `Tenancy.Shared`. `SingleTenantId` is optional, and only when the mode is `Tenancy.Single`. `ValidateNames` defaults to true.

`UseInMemory` copies `Tenancy`, `SingleTenantId`, and `ValidateNames` from `LawnDartOptions` when the store is created. Its callback configures `EventSourcingOptions`. `UseSqlServer` and `UsePostgres` copy those three values onto the store options, then run the callback. The callback can change them. `EnsureValid` runs after that callback.

`RequireTenantId` is an obsolete alias. `true` maps to `Tenancy.Shared`. `false` maps to `Tenancy.Single`.

## Single

`Tenancy.Single` is one tenant in the store.

When `SingleTenantId` is null, a stream id is `{type}:{id}`. A tenant prefix on the stream id, a tenant on event metadata, and `Query.ForTenant` are rejected with `ArgumentException`. `Query.All()` and `Query.ForAllTenants()` read the whole store.

When `SingleTenantId` is set, a stream may be `{type}:{id}` or `{SingleTenantId}:{type}:{id}`. A different prefix or a different metadata tenant is rejected with `ArgumentException`. A query with no tenant, `Query.ForTenant(SingleTenantId)`, and `Query.ForAllTenants()` all read the whole store. `Query.ForTenant` with another id is rejected.

`Tenancy.Shared` with `SingleTenantId` set throws `ArgumentException` from `EnsureValid`.

## Shared

`Tenancy.Shared` keeps many tenants in the same tables.

A stream append needs `{tenantId}:{type}:{id}`. A missing tenant throws `ArgumentException`. When event metadata also has `TenantId`, the two values must match. The comparison is ordinal. A mismatch throws `ArgumentException`.

A dynamic consistency boundary append needs `StreamId.Dcb(tenantId)`. A missing tenant throws `ArgumentException`. A conditional append also needs `TenantId` on the event metadata. An append condition with no tenant of its own is scoped to that metadata tenant. A condition tenant that differs throws `ArgumentException`. `Query.ForAllTenants` on the condition checks every tenant.

`AggregateRepository.SaveAsync` requires `TenantId` on the command metadata and throws `ArgumentException` when it is missing. When `ITenantContextProvider.GetTenantId()` returns a different id, the save throws `InvalidOperationException`.

`DcbRepository` fills `EventMetadata.TenantId` from the command, the provider, or the condition, then calls `StreamId.Dcb` with that id.

## Isolated

`Tenancy.Isolated` is database-per-tenant isolation. `EnsureValid` throws `NotSupportedException` before a store is used. The message says to use `Tenancy.Single` or `Tenancy.Shared`. `TenancyContractTests.Isolated_IsRefusedAtStartup` covers that refusal.

## Queries

`Query.TenantId` is the tenant from `ForTenant`. `Query.AllTenants` is set only by `Query.ForAllTenants()` and its overloads. `ForTenant` copies the query and sets `TenantId`. It rejects a blank id, surrounding whitespace, and a colon. Calling `ForTenant` on a query that already has `AllTenants` throws `InvalidOperationException`.

`Query.ForAllTenants()` matches every event in every tenant. The overloads take query items and set `AllTenants` with `TenantId` left null.

In `Tenancy.Shared`, a query with neither `TenantId` nor `AllTenants` throws `ArgumentException` from these entry points, on the in-memory store, SQL Server, and Postgres:

- `IEventStore.ReadByQueryAsync` and `IEventLog.ReadByQueryAsync`
- `IEventStore.ReadByQueryStreamAsync` and `IEventLog.ReadByQueryStreamAsync`
- `IEventStore.GetMaxSequencePositionAsync` and `IEventLog.GetMaxSequencePositionAsync`
- `IEventStore.Subscribe` and `IEventLogSubscriptions.Subscribe` when the filter is `EventSubscriptionFilter.ForQuery`

`TenancyContractTests.Shared_QueryWithoutTenantOrAllTenants_IsRejectedOnAllEntryPoints` lists those calls.

`ReadStreamAsync` reads a stream id you already have. A subscription whose filter is not a query is not passed through that check. `EventSubscriptionFilter.All()` is that kind of filter. The subscription then reads with `Query.ForAllTenants()`.

A query that has both `TenantId` and `AllTenants` throws `ArgumentException` ("Query cannot specify both TenantId and AllTenants.") on the same read, max-position, and query-subscription calls, and on `AppendAsync` with an `AppendCondition`. `ForTenant` never builds that object. `TenancyContractTests.Shared_QueryWithBothTenantIdAndAllTenants_IsRejected` builds one through JSON and expects the exception.

`TenancyContractTests.Shared_ForTenant_IsolatesReadsMaxPositionAndSubscriptions` and `Shared_ForAllTenants_ReadsAndSubscribesAcrossTenants` cover a scoped read and a cross-tenant read.

## Decision queries

`DcbRepository.PrepareDecisionQuery` runs before a decision read. In `Tenancy.Shared`, when the query has neither `TenantId` nor `AllTenants` and `ITenantContextProvider.GetTenantId()` returns a tenant, the repository calls `ForTenant` with that id. It does not copy `SingleTenantId` onto the query. `SingleTenantId` is written onto event metadata at append time. When the provider returns nothing, the query stays unscoped and the store throws `ArgumentException` on the read.

When `EnforceDcbTenantIsolation` is on and the query has no `tenant:{id}` tag, the repository adds that tag from `GetTenantId()`. A missing id throws `InvalidOperationException`.

## Snapshot identity

`DcbSnapshotId.FromQuery` hashes the query after that preparation. A query with neither `TenantId` nor `AllTenants` is version byte 1. Any other scope is version byte 2: the all-tenants flag, whether a tenant id is present, then the tenant id. The result is 64 lowercase hex characters. `TenantQueryScopeTests.SnapshotId_ChangesWhenTheQueryIsScoped` shows that the three shapes hash differently.

## Tenant ids

`LawnDartNames.ValidateTenantId` rejects an empty id and a colon either way. When `ValidateNames` is true, `default` in any casing is reserved, and the id must match `LawnDartNames.Pattern`: a letter or digit, then letters, digits, `.`, `_`, or `-`, up to 63 characters. Set `ValidateNames` to false to keep an existing id of `default`. A colon is still rejected.

Comparison of two tenant ids is ordinal, so it is case sensitive. `Acme` and `acme` are two tenants. SQL Server stores `tenant_id` with collation `Latin1_General_100_BIN2`. Postgres stores it as `text` with collation `C`. The in-memory store compares with `StringComparison.Ordinal`.

`FixedTenantContextProvider` checks the id in the constructor. Pass `validateNames: false` when `ValidateNames` is false. `AmbientTenantContextProvider` reads `LawnDartOptions` when dependency injection constructs it. `SetTenant` checks the id. A missing header is left unset. The command endpoints in `LawnDart.AspNetCore` return 400 when `X-Tenant-Id` fails that check. See [HTTP commands](HTTP_COMMANDS.md).

## SQL Server tenant_key

SQL Server maps the tenant text to `tenants.tenant_key`. The events row stores that key. Key 0 is the reserved id `default`, for a stream that has no tenant prefix. Later tenants receive new keys. The columns are in [SQL Server tables](SQL_SERVER_TABLES.md#tenants). Postgres keeps the same key 0 row.

## Mapping a request onto a query

A host that receives a tenant id and an all-tenants flag builds one query. The two are never both set. Letting a caller ask for every tenant is an authorization decision the host makes before this call. See [Authorization](AUTHORIZATION.md).

`ITenantContextProvider` is the tenant for the current call. `AddLawnDart` registers `AmbientTenantContextProvider`. Replace it with your own provider. `GetTenantIdRequired` throws `InvalidOperationException` when no tenant is set.

This method is `TenantQuery.ForCaller` in `tests/LawnDart.Tests/EventStore/TenantQueryScopeTests.cs`. `TenantQueryScopeTests.ForCaller_SetsOneScope` runs it.

```csharp
public static Query ForCaller(ITenantContextProvider tenants, bool allTenants)
{
    if (allTenants)
        return Query.ForAllTenants();

    return Query.All().ForTenant(tenants.GetTenantIdRequired());
}
```

`TenantQueryScopeTests.ForTenant_RejectsAnAllTenantsQuery` expects `InvalidOperationException` from `Query.ForAllTenants().ForTenant("acme")`.
