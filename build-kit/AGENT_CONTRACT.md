# Agent contract

Read [skills/BUILD_KIT.md](../skills/BUILD_KIT.md) first, then this file, then [SLICE_SPEC.md](SLICE_SPEC.md). Do not invent types. When the slice is ambiguous or contradicts a rule, stop and list the questions.

## Inputs

- The slice JSON file (`specVersion` `"1"`).
- The LawnDart version: the `Targets LawnDart X.Y` line in `skills/BUILD_KIT.md`, which matches the packages you reference.
- Store: InMemory, SQL Server, or Postgres.
- Tenancy: `Tenancy.Single` or `Tenancy.Shared`. The default in code is `Tenancy.Shared`.

## Outputs

Three projects, named from the slice context. Context `library` is the reference:

| Project | Files |
|---|---|
| `{Context}.Domain` | `Commands.cs`, `Events.cs`, `{State}.cs`, `{Entity}.cs`, `Handlers.cs`, `{Process}Reactor.cs` when the slice has a process, `Projections/` for view DTOs |
| `{Context}.Host` | A static host class with `AddInMemory...`, and `AddSql...` / `AddPostgres...` plus `Initialize...Async` when that store was chosen |
| `{Context}.Domain.Tests` | One test method per `gwt[].name` |

Namespaces match the project names. Reference the packages with `dotnet add package <name> --prerelease`. Use `ProjectReference` only inside this repository.

## Names

| Slice | C# |
|---|---|
| `commands[].name` | `{Name}Command`. First parameter is `Guid Id`, then `fields` in order. `: ICommand`. |
| `events[].name` and `token` | Record `{Name}`. `[EventTypeName("token")]`. Fields start with `Guid Id` and `DateTime Timestamp`. `: IEvent`. |
| `entity.state` | `sealed class {State} : IState`. |
| `entity.kind` `aggregate` | `sealed class {Name} : AggregateRoot<{State}>`. One `Handle` per command. |
| `entity.kind` `dcb` | `sealed class {Name} : DcbEntity<{State}>`. Queries and `Emit`. |
| handler | `{Name}Handler : ICommandHandler<{Name}Command>`. |
| `views[].name` | View class, plus a `ProjectionBase<TView>` with a scope attribute. |
| `process[].name` | `{Name}Reactor : IReactor<{Event}>`. |
| `gwt[].name` | The test method name. |
| `context` | One store: `AddBoundedContext("default")`, including projection stores and `MapProjectionQueries`. More than one store: `AddBoundedContext(context)`. The reference hosts are one store, so they use `"default"` even though the slice says `library`. Unkeyed handlers exist only for `"default"`. |

Handlers create event ids with `Guid.CreateVersion7()`. Events seeded in a test may use `Guid.NewGuid()`, as the testing excerpts do. Either value is stored as given.

## Procedure

1. Read the slice against [SLICE_SPEC.md](SLICE_SPEC.md). List questions and stop if a field type, token, or scenario is missing.
2. Add the packages from [`lawndart-host-setup`](../skills/lawndart-host-setup/SKILL.md).
3. Set tenancy. See [`lawndart-tenancy`](../skills/lawndart-tenancy/SKILL.md).
4. Register the context and the store. See [`lawndart-event-store`](../skills/lawndart-event-store/SKILL.md).
5. Write commands, events, state, the entity, and handlers. See [`lawndart-domain-model`](../skills/lawndart-domain-model/SKILL.md).
6. Write one spec test per `gwt` entry. See [`lawndart-testing`](../skills/lawndart-testing/SKILL.md).
7. If the slice has a process, add the reactor and the transport. See [`lawndart-reactions`](../skills/lawndart-reactions/SKILL.md).
8. If the slice has views, author and host the projections. See [`lawndart-projection-authoring`](../skills/lawndart-projection-authoring/SKILL.md) and [`lawndart-lightweight-projections`](../skills/lawndart-lightweight-projections/SKILL.md).
9. For SQL Server or Postgres, add `Initialize*Async` and call it from a deploy or admin step, once. See [`lawndart-schema-setup`](../skills/lawndart-schema-setup/SKILL.md). The Postgres inbox table layout and the Postgres projection table layout will change in a later release. Recreate those tables then.
10. For HTTP, map commands after `WithCommandHandlers`. See [`lawndart-aspnet-hosting`](../skills/lawndart-aspnet-hosting/SKILL.md).

## Verify

1. `dotnet build` succeeds with no new warnings.
2. The spec tests pass. Each `gwt[].name` is a test method.
3. The host builds a service provider and resolves the command handler.
4. Schema initialization has run once from the deploy step before the first command. The running app does not call it.
5. One HTTP command returns 202 when the host maps HTTP.
6. One projection query returns the view when the slice has a view.

## Do not emit

These members are obsolete or removed. Use the replacement.

| Do not emit | Use |
|---|---|
| `RequireTenantId` | `Tenancy`. The old `true` value was `Tenancy.Shared`. The old `false` value was `Tenancy.Single`. |
| `EventStoreTableName` | `EventsTableName` |
| `StreamRegistryTableName` | `StreamsTableName` |
| `SqlSubscriptionBatchSize` | `SubscriptionBatchSize` |
| `SqlSubscriptionPollInterval` | `SubscriptionPollInterval` |
| `EnableStreamRegistry`, `AutoMaintainRegistry` | The stream registry is always on |
| `PartitionCount`, `Partitioning` | `PositionPartitioning` and `PartitionSize` |
| A `string` stream id | `StreamId` |
| `EventAlreadyAppendedException` | Event ids are not unique. Use an expected version or a condition |

## Exists, but do not use it for a new slice

| Member | Why |
|---|---|
| `IProjector<TState>` | Still public. It is marked `[Experimental]`. Lightweight does not call it. Author `ProjectionBase<TView>`. |
| `AggregateRoot.HandleAsync<TCommand>` | Still virtual, and marked obsolete. The base method throws when something calls it and the type did not override it. Declare `Handle(TCommand)` and persist with `HandleCommandAsync`. |

Do not implement Delegation, Downstream Activity, Event Generator, or State Transformation. See [docs/CES_MATRIX.md](../docs/CES_MATRIX.md).

## Report

When you finish, report the projects you added, the store, the tenancy, the test command and result, the schema step if you used SQL Server or Postgres, and any question you did not answer.
