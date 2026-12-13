# LawnDart.Cli

`lawndart` installs the build kit into an application repository. The tool embeds `skills/` and `build-kit/` from the same commit, so the tool version and the kit version are the same.

## Install

```bash
dotnet tool install -g LawnDart.Cli --prerelease
```

Use `--source` when the package is in a local folder feed.

## Commands

`lawndart kit init` writes the skills and the slice files.
`lawndart kit update` rewrites the files recorded in `.lawndart/kit.json`. An edited file that is no longer in the kit stays recorded as `retired` and is reported on each update until you delete it or pass `--force`.
`lawndart --version` prints the version.
`lawndart kit --help` prints the flags and the exit codes.

A link that points outside the installed kit is rewritten to GitHub. The release tag prefix is `v`. A height build is not a tag, so those links use `main`.

The docs page is `docs/BUILD_KIT.md` in the LawnDart repository.
