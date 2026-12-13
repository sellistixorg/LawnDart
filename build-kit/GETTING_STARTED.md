# Getting started

A slice is a JSON file that names one bounded context: commands, events, an entity, views, optional processes, and given / when / then cases. The field reference is [SLICE_SPEC.md](SLICE_SPEC.md). The schema is [slice.schema.json](slice.schema.json).

Write the file by hand, or map an Eventhesis export with [docs/EVENTHESIS.md](../docs/EVENTHESIS.md). The two reference slices are [library-slice.json](library-slice.json) (aggregate) and [library-dcb-slice.json](library-dcb-slice.json) (dynamic consistency boundary).

## Reference slice

From the repository root:

```bash
dotnet test samples/Library.Domain.Tests
dotnet test samples/Library.Dcb.Domain.Tests
```

Those tests use the in-memory store. They do not need a database.

`samples/Library.Host` is the Postgres host. `dotnet run --project samples/Library.Host -- setup` creates the tables. Starting the app does not. The connection string is `ConnectionStrings:Library`, then `LAWNDART_LIBRARY_POSTGRES`, then the host's default. See `samples/Library.Host/docker-compose.yml`.

`AddInMemoryLibrary` in `samples/Library.Host/LibraryHost.cs` is the in-memory registration. The executable does not call it.

## Your application

1. Pick the store and the tenancy. The default tenancy is `Tenancy.Shared`. The reference hosts pass `Tenancy.Single`.
2. Create `{Context}.Domain`, `{Context}.Host`, and `{Context}.Domain.Tests`. Follow [AGENT_CONTRACT.md](AGENT_CONTRACT.md).
3. Add packages with `dotnet add package <name> --prerelease`. The host skill lists which package each choice needs.
4. Implement the slice. Read [skills/BUILD_KIT.md](../skills/BUILD_KIT.md) first.
5. Build, run the spec tests, and start the host. For SQL Server or Postgres, run schema setup once from a deploy or admin step before the first command. The Postgres inbox table layout and the Postgres projection table layout will change in a later release. Recreate those tables then.

An agent in the application repo can start from the files `lawndart kit init` writes. The tool is `LawnDart.Cli`. The docs page is [docs/BUILD_KIT.md](../docs/BUILD_KIT.md).
