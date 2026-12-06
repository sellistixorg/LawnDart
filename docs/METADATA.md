# Metadata

`AddLawnDart` registers `DefaultMetadataProvider`. `HandleCommandAsync` (aggregate
or DCB) captures a `CommandMetadata` if you omit one, then enriches each
pending event before append. HTTP and `ICommandDispatcher` publish inbound
`MessageContext` on `AmbientMessageContext` first, so the default provider
sees that envelope.

## Three carriers

| Type | Role |
|---|---|
| `MessageContext` | Inbound transport (HTTP, messaging). Correlation, causation, tenant, user, and W3C headers. |
| `CommandMetadata` | Capture at command time. Built by `IMetadataProvider.CaptureCommandMetadata`, or passed into `HandleCommandAsync`. |
| `EventMetadata` | Enrich on append, then the typed session copies it onto the stored record. |

`CaptureCommandMetadata(object? context)` reads `context` as a
`MessageContext`, or `AmbientMessageContext.Current` when `context` is
null. Pass a `MessageContext`. The default provider does not read
`HttpContext`.

## What the default fills

`DefaultMetadataProvider.CaptureCommandMetadata` sets:

- `Timestamp` (`DateTime.UtcNow`)
- `CorrelationId` (`MessageContext.CorrelationId`, else the current W3C
  trace id, else a new GUID)
- `CausationId` (`MessageContext.CausationId`)
- `TenantId` (`MessageContext.TenantId`, else `ITenantContextProvider`)
- `UserId` (`MessageContext.UserId`)
- `TraceId` / `SpanId` (`Activity.Current` when it is W3C, else
  `traceparent` on `MessageContext.Headers`)

`HandleCommandAsync` then runs `CausationId ??= command.Id.ToString()`.
HTTP leaves inbound causation unset, so the command id is the usual value.

`EnrichEventMetadata` copies those fields onto `EventMetadata`, plus
`EventId` and `Timestamp` from the `IEvent`. That `Timestamp` is the event's
own time. The in-memory, SQL Server, and Postgres stores leave it as written.
They assign the commit time when the event is committed. See
[Three clocks](#three-clocks). If `CausationId` is still unset at enrich (a
direct `EnrichEventMetadata` call), it falls back to `CorrelationId`.

Read the stored envelope on `SequencedEvent.Metadata` after
`ReadStreamAsync`.

## Event ids

A typed append stores `IEvent.Id` as the event id. Create it with
`Guid.CreateVersion7()`. A version 7 UUID starts with the time it was made, to
the millisecond, so in text form an id made later sorts after one made earlier.

A raw `IEventLog` append reads `EventId` from the metadata JSON. When the
metadata has no `EventId`, or the value is not a GUID, the store makes a new
version 7 id. `new EventMetadata()` also starts with a new version 7 id.

When one metadata `EventId` is copied onto every event in one append, the first
event keeps it and each later event gets a different id. That id keeps the
version, the variant and, for version 7, the time of the original, and changes
the last four bytes. Sending the same metadata again gives the same ids.

## HTTP headers

`MapLawnDartCommands` builds the inbound `MessageContext` from:

| Header or claim | Field |
|---|---|
| `X-Tenant-Id` | `TenantId` |
| `sub` | `UserId` |
| `traceparent` / `tracestate` | `Headers`; `CorrelationId` is the parent trace id when `traceparent` parses |
| `Idempotency-Key` | `MessageId`; if the body `Id` is empty and the header is a GUID, that GUID becomes `ICommand.Id` |

`TransportType` is `HTTP`. Routes and status codes are on
[HTTP commands](HTTP_COMMANDS.md).

## Tenant id

A tenant id starts with a letter or digit. Then letters, digits, `.`, `_`, or `-`, up to 63 characters. `LawnDartNames` holds the pattern, the limit, `IsValid`, `Validate`, and `ValidateTenantId`.

`default` in any casing is reserved. `ValidateTenantId` rejects `default`, `Default`, and `DEFAULT` when name validation is on. Set `LawnDartOptions.ValidateNames` to false to keep an existing tenant id of `default`. An empty string is rejected either way. A colon is rejected either way. A stream id is `{tenantId}:{type}:{id}` and is split on every colon.

`FixedTenantContextProvider` checks the id in the constructor. Pass `validateNames: false` when `LawnDartOptions.ValidateNames` is false. `AmbientTenantContextProvider` reads that option when dependency injection constructs it, and `SetTenant` checks the id. An `X-Tenant-Id` header that fails the check returns 400. A missing header is left unset.

`HandleCommandAsync` and every store (`InMemoryEventStore`, `SqlServerEventStore`, `PostgresEventStore`) enforce `Tenancy` (`Shared` by default on `LawnDartOptions` and all three store options). In `Tenancy.Shared` mode, a missing tenant id throws, and queries require `Query.ForTenant(...)` or `Query.ForAllTenants(...)`. Set `Tenancy = Tenancy.Single` (with optional `SingleTenantId`) to run a single-tenant store. `Tenancy.Isolated` is refused at startup. `UseInMemory`, `UsePostgres`, and `UseSqlServer` copy `Tenancy`, `SingleTenantId`, and `ValidateNames` onto the store options. An append whose stream id and event metadata name two different tenant ids throws in every mode. The obsolete `RequireTenantId` property remains as an alias (`true` maps to `Shared`, `false` to `Single`).

## Extra fields

These exist on `CommandMetadata` / `EventMetadata` and stay empty on the
default capture path: `UserName`, `AccountId`, `IpAddress`, `UserAgent`,
`AuthorizedBy`, `AuthorizedAt`, `AuthorizationPolicies`, `Custom`.

Fill them by passing `CommandMetadata` into `HandleCommandAsync`, or by
registering `IMetadataProvider`.

```csharp
await repo.HandleCommandAsync(
    counter,
    new IncrementCommand(Guid.NewGuid(), id),
    new CommandMetadata { UserId = "alice", UserName = "Alice" });
```

When `LawnDartOptions.EnableAuthorization` is on and the check succeeds,
`HandleCommandAsync` writes `AuthorizedAt`. The aggregate path also sets
`AuthorizedBy` to `UserId`. The DCB path writes `AuthorizationPolicies`
from the auth result (empty on success).

## Outbox notice

The outbox row is the integration event, not a full copy of the stored
metadata. It keeps the source event id, tenant, correlation, causation, trace
id, span id, the source event's own time (`IEvent.Timestamp`), and the notice's event name and
schema version. `Custom` holds only `lawndart.source-event-id` and
`lawndart.source-event-type`. User, network, account, and authorization fields
stay on the stored event. The row id is the source event id, and that id is
the message id. See [Outbox pattern](OUTBOX_PATTERN.md).

## Schema name and version

The typed session (`EventSession`) stamps `SchemaVersion` from the current
.NET type onto the stored record and onto a copy of `EventMetadata`.
`SchemaName` is the event name. A read copies `SchemaVersion` and
`CommitTimestamp` from the stored record. On SQL Server and Postgres,
`CommitTimestamp` is the `recorded_at` column. The stored record is authority.

See [Event schema versioning](EVENT_SCHEMA_VERSIONING.md).

## Replace the default provider

`AddMetadataProvider<T>` is `AddSingleton`, not `TryAdd`. Call it after
`AddLawnDart`. Repositories resolve `IMetadataProvider` with
`GetRequiredService`, which is the last registration.

```csharp
services.AddLawnDart(o => o.Tenancy = Tenancy.Single);
services.AddMetadataProvider<HostMetadataProvider>();
```

```csharp
public sealed class HostMetadataProvider : IMetadataProvider
{
    private readonly DefaultMetadataProvider _inner = new();

    public CommandMetadata CaptureCommandMetadata(object? context = null)
    {
        var captured = _inner.CaptureCommandMetadata(context);
        captured.AccountId = "ops";
        return captured;
    }

    public EventMetadata EnrichEventMetadata(
        EventMetadata baseMetadata,
        CommandMetadata commandMetadata,
        IEvent @event)
        => _inner.EnrichEventMetadata(baseMetadata, commandMetadata, @event);
}
```

Swap tenant source with `AddTenantContextProvider<T>` when the host is
multi-tenant. Registration names are on the
[extension method index](EXTENSION_METHOD_INDEX.md).

## Three clocks

Definitions stay in the [glossary](GLOSSARY.md#event-clocks).

- **Event time:** `IEvent.Timestamp`. Put the business time on the event.
  Enrich copies it to `EventMetadata.Timestamp`. A typed append with no
  metadata does the same. The in-memory, SQL Server, and Postgres stores
  leave `EventMetadata.Timestamp` as it was written. Time-travel
  (`toTimestamp`) uses that value.
- **Commit time:** the store assigns this when the event is committed.
  The in-memory store sets `RecordedEvent.CommitTimestamp` to
  `DateTime.UtcNow`. SQL Server writes `DateTime.UtcNow` to `recorded_at`.
  Postgres writes `DateTime.UtcNow` cut to whole microseconds, and reuses
  that instant for every retry of the same append. A read copies
  `recorded_at` to `RecordedEvent.CommitTimestamp`. The session copies that
  value to `EventMetadata.CommitTimestamp`. Enrich leaves `CommitTimestamp`
  null.
- **Trace:** `TraceId` / `SpanId` (W3C hex). The Activity clock is not stored
  as a third `DateTime`.

## Related

- [DI Grammar](DI_GRAMMAR.md)
- [HTTP commands](HTTP_COMMANDS.md)
- [Event schema versioning](EVENT_SCHEMA_VERSIONING.md)
- [Glossary](GLOSSARY.md)
