# Contributing to LawnDart

Thank you for your interest in contributing. This guide covers scope,
development setup, project conventions, and the definition of done.

## Scope

LawnDart is pre-1.0 and the public API is still settling. To avoid wasted
effort, please open an issue before starting on any of the following:

- **A new event store backend.** InMemory, SQL Server, and Postgres are the
  supported stores. The Postgres event store is `LawnDart.EventSourcing.Postgres`
  (events, subscriptions, snapshots, and the outbox writer). Postgres projection
  views and checkpoints are `LawnDart.Projections.Lightweight.Postgres`. The
  Postgres inbox is `LawnDart.Messaging.Postgres`. Open an issue before
  starting any other store.
- **A new message transport.** InMemory, RabbitMQ, Azure Service Bus, and
  Amazon SQS are the supported transports. Another transport needs an issue first.
- **Changes that reshape public API surface** — new abstractions, renamed
  members, or altered interfaces.

Bug fixes, tests, documentation, and additions behind the existing abstractions
are always welcome without prior discussion.

## Development setup

### Prerequisites

- [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0) or later
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) is required
  for SQL Server, Postgres, RabbitMQ, Azure Service Bus, and Amazon SQS
  integration tests (Testcontainers)
- PowerShell 7+ or bash

### First build

```bash
git clone https://github.com/sellistixorg/LawnDart.git
cd LawnDart

dotnet restore
dotnet build
```

### Running tests

```bash
# Unit tests only (no Docker). Skips integration tests and benchmarks.
dotnet test --filter "Category!=Integration&Category!=Benchmark"

# All tests except benchmarks (unit, SQL Server, and Postgres integration). Requires Docker.
dotnet test --filter "Category!=Benchmark"
```

SQL Server tests use `MsSqlTestImage.Current` (`mcr.microsoft.com/mssql/server:2025-CU9-GDR1-ubuntu-22.04`). `LAWNDART_MSSQL_IMAGE` overrides that image. `LAWNDART_EXPECT_SQL_MAJOR_VERSION` makes `SqlServerVersionTests` require that major version. `15` is SQL Server 2019 (`MsSqlTestImage.Version2019`). CI sets both for the SQL Server 2019 job.

### Running the Academy demo

```bash
# Zero infrastructure — InMemory backend, .NET 10 only
dotnet run --project demos/LawnDart.Demo.Academy
```

## Branch strategy

| Branch | Purpose |
|---|---|
| `main` | Stable, releasable. All PRs target `main`. |
| `feature/<name>` | New features or pattern implementations |
| `fix/<name>` | Bug fixes |
| `docs/<name>` | Documentation-only changes |

### PR conventions

- PRs must pass CI (build + unit tests + integration tests + DocFX) before merging.
- Each PR should address a single concern.
- PR description must include **what** changed, **why**, and any **trade-offs**.
- Commit subjects: imperative mood, 72 characters or less, no trailing period
  — `Add snapshot strategy resolver`, not `Added...`. Use the commit body for
  **why**, not what.

## Developer Certificate of Origin

Contributions are accepted under the project's [MIT license](LICENSE). To
confirm you have the right to submit your work, sign off every commit:

```bash
git commit -s -m "Add snapshot strategy resolver"
```

That appends a `Signed-off-by` line from your `git config user.name` and
`user.email`, certifying that you agree to the
[Developer Certificate of Origin](https://developercertificate.org/). There is
no separate CLA to sign.

If you forget, add the sign-off retroactively and force-push the branch:

```bash
git commit --amend -s --no-edit   # most recent commit only
git rebase --signoff HEAD~3       # last three commits
git push --force-with-lease
```

### AI-assisted contributions

AI coding assistants are permitted. The sign-off means the same thing when you
use one: it is still **your** certification, and it asserts that you have read
the code, understand why each line is there, and have no reason to believe it
was copied from a source whose license is incompatible with MIT. If you cannot
explain a design decision during review, do not submit it.

Enable your assistant's public-code filtering where it offers one. Large
generated diffs that the author cannot walk through will be closed.

## Definition of done

| Checklist | Requirement |
|---|---|
| Build | `dotnet build` passes |
| Tests | Unit tests cover the new code. SQL Server and Postgres integration tests use `Category=Integration`. The in-memory, SQL Server, and Postgres swap, and the event-log contract, use `Category=Contract` (database legs also `Integration`). Benchmarks use `Category=Benchmark` and stay out of the unit run. |
| XML docs | Public and protected members have `<summary>` documentation |
| Demo | User-facing features are reachable from Academy when relevant |
| Docs | A `docs/` guide is created or updated |
| Changelog | A line is added under `## [Unreleased]` in `CHANGELOG.md` |
| Build kit | When a public API, option, or schema name used in `skills/` changes, update the skill in the same change and run `python3 tools/check-build-kit.py` |

## Check the kit

Run this when you change a skill, a slice, or a public API a skill names.

1. `python3 tools/check-build-kit.py`
2. `dotnet test samples/Library.Domain.Tests`
3. `dotnet test samples/Library.Dcb.Domain.Tests`
4. With Docker: the SQL Server and Postgres library host tests in `tests/LawnDart.Backends.Contract.Tests`.

Hand `skills/BUILD_KIT.md`, the contract, the slice spec, and the skills to an agent in an empty folder. Ask it to implement `build-kit/library-slice.json` and `build-kit/library-dcb-slice.json`. Compare the result to `samples/Library.Domain` and `samples/Library.Dcb.Domain`. Fix skill wording if the agent is confused. Fix the slice if the agent is wrong. Do not commit the throwaway folder.

`build-kit/REGRESSION_PROOF.md` records one manual check: if a public API the sample host uses is removed, the samples stop compiling, and CI builds the samples, so the break is caught. It is not a CI job. The `Targets LawnDart X.Y` line in `skills/BUILD_KIT.md` must stay on the same major.minor as `MinVerMinimumMajorMinor`.

## Coding standards

- Nullable reference types enabled (`<Nullable>enable</Nullable>`).
- Records for commands and events.
- `async`/`await` throughout — never `.Result` or `.Wait()` in production code.
- File-scoped namespaces.
- xUnit for all tests. Use `WaitForAsync` for eventual-consistency assertions.
- Runtime dependencies are limited to `Microsoft.Extensions.*`,
  `Microsoft.AspNetCore.*`, `Microsoft.Data.SqlClient`, `Npgsql` (the .NET
  driver for PostgreSQL, for the Postgres packages), and `OpenTelemetry`.
  Open an issue before adding any new third-party runtime dependency, and
  pin the version in `Directory.Packages.props` rather than the individual
  `.csproj`.

## Project layout

When adding a new source package:

1. Create the project under `src/LawnDart.<Name>/` (Core is `src/LawnDart`).
2. Add it to `LawnDart.sln`.
3. Use `AddLawnDart` / `AddBoundedContext` DI grammar.
4. Add a corresponding test project under `tests/LawnDart.<Name>.Tests/`.
5. Update `CHANGELOG.md` and the package map in `README.md`.

## Releasing

Package versions are derived from git tags by [MinVer](https://github.com/adamralph/minver).
Do not set `<Version>` in the project files.

All twelve packages version in lockstep. To cut a release:

1. Move `CHANGELOG.md` entries from `## [Unreleased]` into a dated heading
   matching the tag (without the `v` prefix).
2. Commit that changelog edit.
3. Tag and push:

```bash
git tag -a v0.1.0-alpha.1 -m "0.1.0-alpha.1"
git push origin v0.1.0-alpha.1
```

The [Release](.github/workflows/release.yml) workflow packs every packable
project, attaches the nupkgs to a GitHub Release, and — once
`NUGET_PUBLISH` is set to `true` and nuget.org Trusted Publishing is
configured for `release.yml` — pushes to nuget.org.

Untagged commits produce a prerelease such as `0.2.0-alpha.0.3` (minor bump
plus commit height). Those must not be published.

## Getting help

- Start with [docs/START_HERE.md](docs/START_HERE.md) and the
  [learning path](docs/learning-path/README.md).
- For bugs, open an issue with a minimal repro and the affected package.
- For questions about the DI grammar, see
  [docs/DI_GRAMMAR.md](docs/DI_GRAMMAR.md) and
  [docs/EXTENSION_METHOD_INDEX.md](docs/EXTENSION_METHOD_INDEX.md).
