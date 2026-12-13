# LawnDart build kit

This file is the entry point for a person and for an agent. Clone the repo at the git tag that matches the LawnDart packages you consume, or run `lawndart kit init` from the `LawnDart.Cli` tool. Then follow the reading order. Do not invent types that are not in a skill.

The kit lives in this repository. Its version is the git tag, and it is the same version as `LawnDart.Cli`. The tool embeds these files at build time.

The kit has 11 skills.

Targets LawnDart 0.7

CI fails when MinVer's `major.minor` is not `0.7`. Height-suffixed versions
such as `0.7.0-alpha.1.1` and `0.7.1-alpha.0.8` still match. A `0.8` tag does
not. Update this line when the kit is reviewed for that minor.

## Who it is for

A person reads [build-kit/GETTING_STARTED.md](../build-kit/GETTING_STARTED.md) and the docs page [docs/BUILD_KIT.md](../docs/BUILD_KIT.md).

An agent reads this file, [build-kit/AGENT_CONTRACT.md](../build-kit/AGENT_CONTRACT.md), and [build-kit/SLICE_SPEC.md](../build-kit/SLICE_SPEC.md), then the skills in the order below. The contract names the projects, the file names, and the checks.

## Quick start

Person: install the tool, or clone the tag, and follow [build-kit/GETTING_STARTED.md](../build-kit/GETTING_STARTED.md).

Agent: read this file and the contract. Implement the slice you were given. Stop and list questions when the slice is ambiguous.

`lawndart kit init` writes the skills and the slice files into an application repo. `lawndart kit update` rewrites the files the tool owns. Flags and exit codes are on [docs/BUILD_KIT.md](../docs/BUILD_KIT.md).

## Generic slice spec

The kit is written against a modelling-tool-neutral slice:

| Concept | Meaning |
|---|---|
| Command | Intent to change something. One handler. |
| Event | Immutable fact already committed. Catalog token is stable. |
| Entity | Consistency boundary that owns decision state (aggregate or DCB). |
| View | Read model folded from events. Not the entity's decision state. |
| Process | Reaction or follow-on work after events (optional). |
| GWT | Given / when / then proof that the slice behaves. |
| Vertical slice | One named bounded context that hosts the above. |

Every key is defined in [build-kit/SLICE_SPEC.md](../build-kit/SLICE_SPEC.md). The JSON Schema is [build-kit/slice.schema.json](../build-kit/slice.schema.json).

Skills teach how those concepts become LawnDart types. They never name a modelling tool.

A modelling tool is an adapter that maps its export onto this spec:

| Adapter | Input | Doc |
|---|---|---|
| Eventhesis (first) | Slice-based JSON event model | [docs/EVENTHESIS.md](../docs/EVENTHESIS.md) |

Another modelling tool is one new adapter page. Skills stay as they are.

## Reading order

1. This file.
2. [build-kit/AGENT_CONTRACT.md](../build-kit/AGENT_CONTRACT.md) and [build-kit/SLICE_SPEC.md](../build-kit/SLICE_SPEC.md).
3. The adapter for the model you were given (Eventhesis, [docs/EVENTHESIS.md](../docs/EVENTHESIS.md)). Skip if the input is already the generic spec.
4. Skills, in this order:
   1. [`lawndart-host-setup`](lawndart-host-setup/SKILL.md): hub, packages, registration order
   2. [`lawndart-tenancy`](lawndart-tenancy/SKILL.md): `Tenancy.Single` and `Tenancy.Shared`
   3. [`lawndart-event-store`](lawndart-event-store/SKILL.md): `UseInMemory` / `UseSqlServer` / `UsePostgres`
   4. [`lawndart-schema-setup`](lawndart-schema-setup/SKILL.md): `Initialize*Async` from a deploy or admin step
   5. [`lawndart-bounded-context`](lawndart-bounded-context/SKILL.md): named contexts, handlers
   6. [`lawndart-domain-model`](lawndart-domain-model/SKILL.md): commands, events, aggregates, DCB
   7. [`lawndart-testing`](lawndart-testing/SKILL.md): `AggregateSpec` / `DcbSpec`
   8. [`lawndart-reactions`](lawndart-reactions/SKILL.md): `IReactor`, inbox, transports
   9. [`lawndart-lightweight-projections`](lawndart-lightweight-projections/SKILL.md): host the read model
   10. [`lawndart-projection-authoring`](lawndart-projection-authoring/SKILL.md): projection classes
   11. [`lawndart-aspnet-hosting`](lawndart-aspnet-hosting/SKILL.md): HTTP commands and auth
5. Required docs:
   - [docs/DI_GRAMMAR.md](../docs/DI_GRAMMAR.md)
   - [docs/HTTP_COMMANDS.md](../docs/HTTP_COMMANDS.md)
   - [docs/testing/BDD_TESTING.md](../docs/testing/BDD_TESTING.md)
   - [docs/DCB_PATTERNS.md](../docs/DCB_PATTERNS.md)
   - [docs/STREAM_IDS.md](../docs/STREAM_IDS.md)
   - [docs/TAGGING.md](../docs/TAGGING.md)
   - [docs/SCHEMA_INITIALIZATION.md](../docs/SCHEMA_INITIALIZATION.md)
   - [docs/learning-path/06-reactions.md](../docs/learning-path/06-reactions.md)
6. Canonical demo input: [`build-kit/library-slice.json`](../build-kit/library-slice.json).
   Reference implementation: [`samples/Library.Domain`](../samples/Library.Domain),
   [`samples/Library.Host`](../samples/Library.Host), and
   [`samples/Library.Domain.Tests`](../samples/Library.Domain.Tests).
   DCB alternate: [`build-kit/library-dcb-slice.json`](../build-kit/library-dcb-slice.json),
   [`samples/Library.Dcb.Domain`](../samples/Library.Dcb.Domain),
   [`samples/Library.Dcb.Host`](../samples/Library.Dcb.Host), and
   [`samples/Library.Dcb.Domain.Tests`](../samples/Library.Dcb.Domain.Tests).
   Academy (`demos/LawnDart.Demo.Academy` / `Academy.WebApi`) is the
   runnable host, not the excerpt source.

Supporting material (not required to implement a slice): the
[learning path](../docs/learning-path/README.md) and per-package pages under
[docs/packages/](../docs/packages/README.md).

## Rules

- Register handlers with `WithCommandHandlers<TMarker>()` on the bounded
  context. `AddLawnDartHttpCommands` only maps routes.
- Aggregates and DCB entities declare closed `Handle(TCommand)`. Persist with
  `HandleCommandAsync`. Do not implement the four cells [docs/CES_MATRIX.md](../docs/CES_MATRIX.md) marks as planned: Delegation, Downstream Activity, Event Generator, and State Transformation. Those cells have no public type.
- Tenancy and schema setup have their own skills. Link those skills. Do not copy their rules into another skill.
- The default tenancy is `Tenancy.Shared`. It requires a tenant id on every write. The reference hosts pass `Tenancy.Single`. See [`lawndart-tenancy`](lawndart-tenancy/SKILL.md).
- Schema initialization is a deploy or admin step. The running app does not call it. See [`lawndart-schema-setup`](lawndart-schema-setup/SKILL.md).
- Every code block in `skills/` is excerpted from the reference slice
  (`samples/Library.Domain`, `samples/Library.Host`,
  `samples/Library.Domain.Tests`, and the DCB projects). A block may also
  quote a test file named in `tools/check-build-kit.py`.
- Consume the LawnDart package version that matches the tag you cloned, or the package version your project pins. Generating from a newer commit against an older pin is the drift this `Targets` line exists to catch.

## Check the kit

Run this when you change a skill, a slice, or a public API a skill names.

1. `python3 tools/check-build-kit.py`
2. `dotnet test samples/Library.Domain.Tests`
3. `dotnet test samples/Library.Dcb.Domain.Tests`
4. With Docker: the SQL Server and Postgres library host tests in `tests/LawnDart.Backends.Contract.Tests`.

Hand this file, the contract, the slice spec, and the skills to an agent in an empty folder. Ask it to implement [`build-kit/library-slice.json`](../build-kit/library-slice.json) and [`build-kit/library-dcb-slice.json`](../build-kit/library-dcb-slice.json). Compare the result to `samples/Library.Domain` and `samples/Library.Dcb.Domain`. Fix skill wording if the agent is confused. Fix the slice if the agent is wrong. Do not commit the throwaway folder.

[`build-kit/REGRESSION_PROOF.md`](../build-kit/REGRESSION_PROOF.md) records one manual check: if a public API the sample host uses is removed, the samples stop compiling, and CI builds the samples, so the break is caught. It is not a CI job.
