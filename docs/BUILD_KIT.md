# Build kit

The build kit turns a slice JSON file into a LawnDart host: commands, events, an entity, tests, and, when the slice has them, a projection and a reaction.

The files live in the LawnDart repository under `skills/` and `build-kit/`. Clone the tag that matches the packages you reference. The same files ship in the `LawnDart.Cli` tool. The tool version is the kit version.

## Install the tool

```bash
dotnet tool install -g LawnDart.Cli --prerelease
```

`lawndart kit init` writes the kit into the current directory. `lawndart kit update` rewrites the files the tool owns.

## init

```text
lawndart kit init [--claude] [--cursor] [--copilot] [--agents-md] [--path <dir>] [--force]
```

| Flag | What it writes |
|---|---|
| `--claude` | `.claude/skills/<skill>/SKILL.md` for every skill, and a LawnDart section in `CLAUDE.md` |
| `--cursor` | `.cursor/skills/<skill>/SKILL.md`, `.cursor/rules/lawndart.mdc`, and a LawnDart section in `AGENTS.md` |
| `--copilot` | A LawnDart section in `.github/copilot-instructions.md`, and `.github/instructions/lawndart-*.instructions.md` |
| `--agents-md` | A LawnDart section in `AGENTS.md` only |
| `--path <dir>` | Directory to write into. The default is the working directory. |
| `--force` | Overwrite an owned file you have edited |

Pass several target flags together. With no target flag, the tool looks for `.claude`, `.cursor`, and `.github`. It writes each one that exists. If none exist, it uses `--agents-md`.

Every run also copies `skills/` and `build-kit/` into `lawndart/`, so the slice spec, the schema, the example slices, and the skills stay in the same layout as the repository.

Sections in `CLAUDE.md`, `AGENTS.md`, and `.github/copilot-instructions.md` sit between `<!-- lawndart-kit:begin -->` and `<!-- lawndart-kit:end -->`. The tool replaces that section and leaves the rest of the file.

`.lawndart/kit.json` records the tool version, the targets, and each owned file with a SHA-256 of what the tool wrote. A shared file records the hash of the marked section.

Running init again, with the same flags and no edits, does not change those files.

## update

`lawndart kit update` reads `.lawndart/kit.json`. It rewrites owned files whose bytes still match the recorded hash, and it replaces marked sections that still match. If you edited an owned file, the tool leaves it and prints the path. `--force` overwrites those files. A file that is no longer in the kit is deleted when it still matches. An edited file that left the kit stays on disk, is kept in `kit.json` as `retired`, and is printed again on each update until you delete it or pass `--force`. `--path` selects the directory.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | The command finished. Init or update wrote or left matching files. |
| 1 | The arguments are wrong, `.lawndart/kit.json` is missing on update, or a file could not be written. |
| 2 | Update or init left at least one owned file in place because its contents no longer match the hash. |

`lawndart --version` prints the tool version and exits 0. `lawndart kit --help` prints the commands and exits 0.

## Use it with an agent

Install the kit, then ask:

```text
Read lawndart/skills/BUILD_KIT.md, lawndart/build-kit/AGENT_CONTRACT.md, and lawndart/build-kit/SLICE_SPEC.md.
Implement lawndart/build-kit/library-slice.json for context Library on SQL Server with Tenancy.Single.
Do not invent types. Stop and list questions if the slice is ambiguous.
```

Repeat with `lawndart/build-kit/library-dcb-slice.json` for the dynamic consistency boundary, and with Postgres when that is the store. The Postgres inbox table layout and the Postgres projection table layout will change in a later release. Recreate those tables then.

## Verify

Build the projects. Run the spec tests. Resolve the host. For SQL Server or Postgres, run schema setup once before the first command. When the host maps HTTP, one command returns 202 and one projection query returns the view.

The repository check is `python3 tools/check-build-kit.py`. It checks the Targets line, skill frontmatter, links, code excerpts, the slice schema, and the skill count.

## Version

Clone the git tag that matches your package versions. A height-suffixed build such as `0.7.0-alpha.1.1` still matches Targets `0.7`. The Targets line in `skills/BUILD_KIT.md` is the kit's declared minor. `LawnDart.Cli` embeds the kit from the same commit, so the tool and the kit stay on one version.

`LawnDart.Cli` rewrites a link that is not inside the installed kit to a GitHub URL. Release tags use the `v` prefix (`v0.7.0-alpha.8` for version `0.7.0-alpha.8`). A height build such as `0.7.0-alpha.8.32` is not a tag, so those links use `main`.

The skill files in this repository:

- [skills/BUILD_KIT.md](https://github.com/sellistixorg/LawnDart/blob/main/skills/BUILD_KIT.md)
- [build-kit/SLICE_SPEC.md](https://github.com/sellistixorg/LawnDart/blob/main/build-kit/SLICE_SPEC.md)
- [build-kit/GETTING_STARTED.md](https://github.com/sellistixorg/LawnDart/blob/main/build-kit/GETTING_STARTED.md)
- [build-kit/AGENT_CONTRACT.md](https://github.com/sellistixorg/LawnDart/blob/main/build-kit/AGENT_CONTRACT.md)
