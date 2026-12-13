# LawnDart

Read `lawndart/skills/BUILD_KIT.md` first, then `lawndart/build-kit/AGENT_CONTRACT.md` and `lawndart/build-kit/SLICE_SPEC.md`. Do not invent types that are not in a skill.

The skills are in `lawndart/skills/`. The same text is copied to `.cursor/skills/`, `.claude/skills/`, or `.github/instructions/` when `lawndart kit init` was run with that flag.

The slice examples and the schema are in `lawndart/build-kit/`. Implement the slice you were given. Stop and list questions when a field, token, or scenario is missing.

Schema setup is a deploy or admin step. The running app does not call it. `Tenancy.Shared` is the default and requires a tenant id on every write.

Verify with `dotnet build` and the spec tests. For SQL Server or Postgres, run the initialize method once before the first command.

The kit version is the `LawnDart.Cli` tool version and the git tag of the LawnDart packages. Clone that tag when you need the repository itself. `lawndart kit update` rewrites the files the tool owns. It leaves a file you edited unless you pass `--force`.
