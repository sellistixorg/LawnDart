# LawnDart.Cli

`lawndart` installs the build kit into an application repository. The tool embeds `skills/` and `build-kit/` from the same commit, so the tool version and the kit version are the same.

## Install

```bash
dotnet tool install -g LawnDart.Cli --prerelease
```

Use `--source` when the package is in a local folder feed.

## Commands

`lawndart kit init` writes the skills and the slice files.
`lawndart kit update` rewrites the files recorded in `.lawndart/kit.json`.
`lawndart --version` prints the version.
`lawndart kit --help` prints the flags and the exit codes.

The docs page is `docs/BUILD_KIT.md` in the LawnDart repository.
