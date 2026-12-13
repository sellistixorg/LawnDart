# Agent skills

Consumer-facing [Agent Skills](https://agentskills.io/specification) for apps
built on LawnDart NuGet packages.

**Start at [BUILD_KIT.md](BUILD_KIT.md).** That file is the entry point:
reading order, the generic slice spec, modelling-tool adapters, and
`Targets LawnDart X.Y`. Do not treat this README as the kit.

The kit has 11 skills. They teach LawnDart. They do not name a modelling tool.

| Skill | Purpose |
|---|---|
| `lawndart-host-setup` | Hub: frozen surface, packages, registration order |
| `lawndart-tenancy` | `Tenancy.Single` and `Tenancy.Shared`, `Query.All().ForTenant`, `Query.ForAllTenants` |
| `lawndart-event-store` | `UseInMemory` / `UseSqlServer` / `UsePostgres`. Log is `IEventLog`; app API is `IEventStore`. |
| `lawndart-schema-setup` | `Initialize*Async` and `Verify*Async` from a deploy or admin step |
| `lawndart-bounded-context` | Named contexts and command handlers |
| `lawndart-domain-model` | Events, commands, aggregates, DCB, stream IDs |
| `lawndart-testing` | `AggregateSpec` / `DcbSpec` given / when / then |
| `lawndart-reactions` | `IReactor`, `AddReactor`, in-process / RabbitMQ / Azure Service Bus / Amazon SQS |
| `lawndart-lightweight-projections` | `WithProjections`, stores, `MapProjectionQueries` |
| `lawndart-projection-authoring` | Projection classes and view keys |
| `lawndart-aspnet-hosting` | `MapLawnDartCommands`, HTTP auth |
