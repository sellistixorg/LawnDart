#!/usr/bin/env python3
"""Checks for the LawnDart build kit. Standard library only.

Prints the file and line for each failure. Exit 0 when every check passes.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SKILLS = ROOT / "skills"
BUILD_KIT = ROOT / "build-kit"
DOCS_KIT = ROOT / "docs" / "BUILD_KIT.md"
CSPROJ = ROOT / "src" / "LawnDart" / "LawnDart.csproj"
TARGETS = re.compile(r"^Targets LawnDart (\d+\.\d+)\s*$", re.M)
SKILL_COUNT = re.compile(r"The kit has (\d+) skills")
FRONTMATTER = re.compile(r"^---\n(.*?)\n---\n", re.S)
LINK = re.compile(r"\[[^\]]*\]\(([^)]+)\)")
FENCE = re.compile(r"```([^\n`]*)\n(.*?)```", re.S)
TICK = re.compile(r"`([^`\n]+)`")
DASHES = ("\u2013", "\u2014")
JARGON = (
    "fail closed",
    "unknown family",
    "codec-id mismatch",
    "rdy-",
)
CSHARP_LANGS = {"cs", "c#", "csharp"}
REPO_ROOTS = (
    "skills/",
    "build-kit/",
    "docs/",
    "samples/",
    "src/",
    "tests/",
    "tools/",
    "demos/",
    ".github/",
    ".cursor/",
)
# C# lines may also come from these test files. samples/**/*.cs is always included.
EXTRA_CSHARP = (
    "tests/LawnDart.Backends.Contract.Tests/SqlLibraryHostTests.cs",
    "tests/LawnDart.Backends.Contract.Tests/PostgresLibraryHostTests.cs",
)
SLICE_TESTS = {
    "build-kit/library-slice.json": "samples/Library.Domain.Tests",
    "build-kit/library-dcb-slice.json": "samples/Library.Dcb.Domain.Tests",
}
KIT_GLOBS = ("skills", "build-kit")


class Report:
    def __init__(self) -> None:
        self.errors: list[str] = []

    def add(self, path: Path | str, line: int | None, message: str) -> None:
        rel = path
        if isinstance(path, Path):
            try:
                rel = path.relative_to(ROOT).as_posix()
            except ValueError:
                rel = str(path)
        where = f"{rel}:{line}" if line else str(rel)
        self.errors.append(f"{where}: {message}")


def kit_files() -> list[Path]:
    files: list[Path] = []
    for folder in KIT_GLOBS:
        files.extend(p for p in (ROOT / folder).rglob("*") if p.is_file())
    if DOCS_KIT.exists():
        files.append(DOCS_KIT)
    eventhesis = ROOT / "docs" / "EVENTHESIS.md"
    if eventhesis.exists():
        files.append(eventhesis)
    return files


def skill_dirs() -> list[Path]:
    return sorted(p for p in SKILLS.iterdir() if p.is_dir() and (p / "SKILL.md").is_file())


def check_target(report: Report) -> None:
    text = (SKILLS / "BUILD_KIT.md").read_text(encoding="utf-8")
    match = TARGETS.search(text)
    if match is None:
        report.add(SKILLS / "BUILD_KIT.md", None, "must contain a line: Targets LawnDart X.Y")
        return

    declared = match.group(1)
    major, minor = declared.split(".")
    result = subprocess.run(
        [
            "dotnet",
            "msbuild",
            str(CSPROJ),
            "-t:MinVer",
            "-getProperty:MinVerVersion",
            "-p:MinVerVerbosity=quiet",
            "-nologo",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    combined = (result.stdout or "") + (result.stderr or "")
    if result.returncode != 0:
        if "MSB4057" in combined or "MinVer" in combined and "does not exist" in combined:
            report.add(
                CSPROJ,
                None,
                "MinVer target is missing. Restore first: dotnet restore src/LawnDart/LawnDart.csproj",
            )
            return
        report.add(CSPROJ, None, "MinVer failed:\n" + combined.strip())
        return

    lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if not lines:
        report.add(CSPROJ, None, "MinVer produced no version.")
        return

    version = lines[-1]
    parsed = re.match(r"^(\d+)\.(\d+)", version)
    if parsed is None:
        report.add(CSPROJ, None, f"MinVer produced an unparseable version: {version!r}")
        return

    if (parsed.group(1), parsed.group(2)) != (major, minor):
        declared_n = (int(major), int(minor))
        actual_n = (int(parsed.group(1)), int(parsed.group(2)))
        hint = "Update the Targets line in skills/BUILD_KIT.md."
        if declared_n > actual_n:
            hint = (
                "The Targets line is ahead of MinVer. "
                "Bump MinVerMinimumMajorMinor in Directory.Build.props to the same major.minor, "
                "in the same change as the Targets line."
            )
        report.add(
            SKILLS / "BUILD_KIT.md",
            None,
            f"Build kit targets LawnDart {declared} but MinVer is {version}. {hint}",
        )
        return

    print(f"OK: Targets LawnDart {declared} matches MinVer {version}")


def check_frontmatter(report: Report) -> None:
    for folder in skill_dirs():
        path = folder / "SKILL.md"
        text = path.read_text(encoding="utf-8")
        match = FRONTMATTER.match(text)
        if match is None:
            report.add(path, 1, "SKILL.md must start with YAML frontmatter")
            continue
        block = match.group(1)
        name = _yaml_value(block, "name")
        description = _yaml_value(block, "description")
        if name != folder.name:
            report.add(path, 2, f"frontmatter name is {name!r}; folder is {folder.name!r}")
        if not description:
            report.add(path, 3, "frontmatter description is missing")


def _yaml_value(block: str, key: str) -> str | None:
    match = re.search(rf"^{re.escape(key)}:\s*(.*)$", block, re.M)
    if match is None:
        return None
    return match.group(1).strip().strip('"').strip("'")


def check_skill_count(report: Report) -> None:
    count = len(skill_dirs())
    for path in (SKILLS / "README.md", SKILLS / "BUILD_KIT.md"):
        text = path.read_text(encoding="utf-8")
        found = SKILL_COUNT.findall(text)
        if not found:
            report.add(path, None, "must contain 'The kit has N skills'")
            continue
        if any(int(n) != count for n in found):
            report.add(path, None, f"skill count says {found}; skill folders: {count}")
    print(f"OK: {count} skill folders")


def check_links_and_paths(report: Report) -> None:
    for path in kit_files():
        if path.suffix.lower() not in {".md", ".mdc"}:
            continue
        text = path.read_text(encoding="utf-8")
        for match in LINK.finditer(text):
            target = match.group(1).strip()
            if target.startswith(("http://", "https://", "mailto:")):
                continue
            target = target.split("#", 1)[0].strip()
            if not target:
                continue
            line = text[: match.start()].count("\n") + 1
            resolved = (path.parent / target).resolve()
            if not resolved.exists():
                report.add(path, line, f"link does not resolve: {target}")
        for match in TICK.finditer(text):
            token = match.group(1).strip()
            if "/" not in token or " " in token or token.startswith(("http://", "https://")):
                continue
            if any(ch in token for ch in "*<>{}|"):
                continue
            normalized = token.lstrip("./")
            if not normalized.startswith(REPO_ROOTS):
                continue
            line = text[: match.start()].count("\n") + 1
            if not (ROOT / normalized).exists():
                report.add(path, line, f"repo path does not exist: {token}")


def csharp_corpus() -> set[str]:
    lines: set[str] = set()
    for path in (ROOT / "samples").rglob("*.cs"):
        _add_lines(lines, path)
    for rel in EXTRA_CSHARP:
        path = ROOT / rel
        if not path.is_file():
            raise SystemExit(f"missing excerpt source {rel}")
        _add_lines(lines, path)
    return lines


def _add_lines(sink: set[str], path: Path) -> None:
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if line:
            sink.add(line)


def is_trivial_csharp(line: str) -> bool:
    if not line:
        return True
    if line.startswith("//") or line.startswith("/*") or line.startswith("*"):
        return True
    if line in {"{", "}", "};"}:
        return True
    return False


def _looks_like_csharp(body: str) -> bool:
    return any(token in body for token in ("public ", "using ", "await ", "namespace ", "sealed "))


def check_excerpts(report: Report) -> None:
    corpus = csharp_corpus()
    for path in SKILLS.rglob("*.md"):
        text = path.read_text(encoding="utf-8")
        for fence in FENCE.finditer(text):
            lang = fence.group(1).strip().lower()
            body = fence.group(2)
            base = text[: fence.start()].count("\n") + 1
            if lang == "":
                if _looks_like_csharp(body):
                    report.add(path, base, "C# fence needs a label: cs, c#, or csharp")
                continue
            if lang not in CSHARP_LANGS:
                continue
            for offset, raw in enumerate(body.splitlines(), start=1):
                line = raw.strip()
                if is_trivial_csharp(line):
                    continue
                if line not in corpus:
                    report.add(path, base + offset, f"C# line is not in samples or the named tests: {line}")


def prose_scan_files() -> list[tuple[Path, str | None]]:
    """Files to scan for dashes and jargon. None means the whole file."""
    found: list[tuple[Path, str | None]] = []
    seen: set[Path] = set()

    def add(path: Path, only: str | None = None) -> None:
        resolved = path.resolve()
        if resolved in seen or not path.is_file():
            return
        seen.add(resolved)
        found.append((path, only))

    for path in kit_files():
        if path.suffix.lower() in {".md", ".mdc", ".json"} or path.name == "SKILL.md":
            add(path)
    cli = ROOT / "src" / "LawnDart.Cli"
    if cli.is_dir():
        for path in cli.rglob("*"):
            if path.suffix.lower() in {".cs", ".md"}:
                add(path)
    for rel in ("docs/WHY.md", "README.md", "docs/BUILD_KIT.md", "docs/EVENTHESIS.md"):
        add(ROOT / rel)
    add(ROOT / "CHANGELOG.md", "unreleased")
    return found


def _scan_text(report: Report, path: Path, text: str, line_offset: int = 0) -> None:
    for index, raw in enumerate(text.splitlines(), start=1):
        for dash in DASHES:
            if dash in raw:
                report.add(path, line_offset + index, "contains an en dash or em dash")
                break
        lower = raw.lower()
        for phrase in JARGON:
            if phrase in lower:
                report.add(path, line_offset + index, f"contains jargon {phrase!r}")


def check_dashes_and_phrases(report: Report) -> None:
    for path, only in prose_scan_files():
        text = path.read_text(encoding="utf-8")
        if only == "unreleased":
            start = text.find("## [Unreleased]")
            if start < 0:
                report.add(path, None, "CHANGELOG.md has no [Unreleased] section")
                continue
            offset = text[:start].count("\n")
            rest = text[start:]
            nxt = rest.find("\n## ", 1)
            section = rest if nxt < 0 else rest[:nxt]
            _scan_text(report, path, section, offset)
            continue
        _scan_text(report, path, text)


def check_slices(report: Report) -> None:
    schema_path = BUILD_KIT / "slice.schema.json"
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    for path in sorted(BUILD_KIT.glob("*slice.json")):
        try:
            instance = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            report.add(path, exc.lineno, f"invalid JSON: {exc.msg}")
            continue
        for message in validate(instance, schema, schema, "$"):
            report.add(path, None, message)
        _check_slice_conventions(report, path, instance)
        rel = path.relative_to(ROOT).as_posix()
        tests = SLICE_TESTS.get(rel)
        if tests is None:
            continue
        methods = _test_methods(ROOT / tests)
        for case in instance.get("gwt") or []:
            name = case.get("name")
            if isinstance(name, str) and name not in methods:
                report.add(path, None, f"gwt name {name!r} is not a test method in {tests}")
    print("OK: slice files")


def _test_methods(project: Path) -> set[str]:
    names: set[str] = set()
    pattern = re.compile(r"\b(?:Task|void)\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(")
    for path in project.rglob("*.cs"):
        names.update(pattern.findall(path.read_text(encoding="utf-8")))
    return names


def _check_slice_conventions(report: Report, path: Path, instance: dict) -> None:
    for command in instance.get("commands") or []:
        for field in command.get("fields") or []:
            if isinstance(field, dict) and field.get("name") == "Id":
                report.add(path, None, f"command {command.get('name')} fields include Id; the record adds Guid Id itself")
    entity = instance.get("entity") or {}
    if entity.get("kind") == "dcb" and not entity.get("queries"):
        report.add(path, None, "dcb entity requires queries")


def validate(instance: object, schema: dict, root: dict, path: str) -> list[str]:
    schema = _resolve(schema, root)
    errors: list[str] = []
    if "allOf" in schema:
        for sub in schema["allOf"]:
            errors.extend(validate(instance, sub, root, path))
    if "if" in schema:
        if not validate(instance, schema["if"], root, path):
            if "then" in schema:
                errors.extend(validate(instance, schema["then"], root, path))
        elif "else" in schema:
            errors.extend(validate(instance, schema["else"], root, path))
    if "const" in schema and instance != schema["const"]:
        errors.append(f"{path}: expected {schema['const']!r}")
    if "enum" in schema and instance not in schema["enum"]:
        errors.append(f"{path}: {instance!r} is not one of {schema['enum']}")
    expected = schema.get("type")
    if expected is not None and not _type_ok(instance, expected):
        errors.append(f"{path}: expected {expected}")
        return errors
    if expected == "object" or (expected is None and "properties" in schema):
        if not isinstance(instance, dict):
            return errors
        props = schema.get("properties") or {}
        required = schema.get("required") or []
        for key in required:
            if key not in instance:
                errors.append(f"{path}: missing {key}")
        additional = schema.get("additionalProperties", True)
        for key, value in instance.items():
            if key in props:
                errors.extend(validate(value, props[key], root, f"{path}.{key}"))
            elif additional is False:
                errors.append(f"{path}: unexpected {key}")
            elif isinstance(additional, dict):
                errors.extend(validate(value, additional, root, f"{path}.{key}"))
        minimum = schema.get("minProperties")
        if isinstance(minimum, int) and len(instance) < minimum:
            errors.append(f"{path}: needs at least {minimum} properties")
    if expected == "array" and isinstance(instance, list):
        minimum = schema.get("minItems")
        if isinstance(minimum, int) and len(instance) < minimum:
            errors.append(f"{path}: needs at least {minimum} items")
        prefix = schema.get("prefixItems") or []
        item_schema = schema.get("items")
        for index, value in enumerate(instance):
            if index < len(prefix):
                errors.extend(validate(value, prefix[index], root, f"{path}[{index}]"))
            elif isinstance(item_schema, dict):
                errors.extend(validate(value, item_schema, root, f"{path}[{index}]"))
    if expected == "string" and isinstance(instance, str):
        minimum = schema.get("minLength")
        if isinstance(minimum, int) and len(instance) < minimum:
            errors.append(f"{path}: shorter than {minimum}")
        pattern = schema.get("pattern")
        if isinstance(pattern, str) and re.fullmatch(pattern, instance) is None:
            errors.append(f"{path}: {instance!r} does not match {pattern}")
    return errors


def _resolve(schema: dict, root: dict) -> dict:
    seen: set[str] = set()
    while isinstance(schema, dict) and "$ref" in schema:
        ref = schema["$ref"]
        if ref in seen:
            raise SystemExit(f"schema cycle at {ref}")
        seen.add(ref)
        if not isinstance(ref, str) or not ref.startswith("#/"):
            raise SystemExit(f"unsupported $ref {ref}")
        node: object = root
        for part in ref[2:].split("/"):
            if not isinstance(node, dict) or part not in node:
                raise SystemExit(f"$ref not found: {ref}")
            node = node[part]
        if not isinstance(node, dict):
            raise SystemExit(f"$ref is not an object: {ref}")
        schema = node
    return schema


def _type_ok(instance: object, expected: str) -> bool:
    if expected == "object":
        return isinstance(instance, dict)
    if expected == "array":
        return isinstance(instance, list)
    if expected == "string":
        return isinstance(instance, str)
    if expected == "boolean":
        return isinstance(instance, bool)
    if expected == "integer":
        return isinstance(instance, int) and not isinstance(instance, bool)
    if expected == "number":
        return isinstance(instance, (int, float)) and not isinstance(instance, bool)
    return False


def check_eventhesis_fields(report: Report) -> None:
    """Every backticked field path in the Eventhesis mapping exists in a fixture."""
    doc = ROOT / "docs" / "EVENTHESIS.md"
    fixture_dir = BUILD_KIT / "eventhesis"
    if not doc.is_file():
        report.add(doc, None, "docs/EVENTHESIS.md is missing")
        return
    text = doc.read_text(encoding="utf-8")
    marker = "## Field mapping"
    if marker not in text:
        report.add(doc, None, "Field mapping heading is missing")
        return
    if not fixture_dir.is_dir():
        report.add(fixture_dir, None, "Eventhesis fixtures directory is missing")
        return
    fixtures = list(fixture_dir.glob("*.json"))
    if not fixtures:
        report.add(fixture_dir, None, "Eventhesis fixtures are missing")
        return
    known: set[str] = set()
    for path in fixtures:
        _collect_paths(json.loads(path.read_text(encoding="utf-8")), "", known)
    section = text.split(marker, 1)[1]
    # Stop at the next heading of the same or higher level.
    section = re.split(r"\n## ", section, maxsplit=1)[0]
    section_start = text.index(marker)
    for raw in section.splitlines():
        if not raw.startswith("|"):
            continue
        cells = [cell.strip() for cell in raw.strip().strip("|").split("|")]
        if not cells:
            continue
        match = re.fullmatch(r"`([^`]+)`", cells[0])
        if match is None:
            continue
        token = match.group(1).strip()
        if not _looks_like_field_path(token):
            continue
        line = text[: section_start].count("\n") + section[: section.index(raw)].count("\n") + 1
        if token not in known:
            report.add(doc, line, f"Eventhesis field is not in the fixtures: {token}")


def _looks_like_field_path(token: str) -> bool:
    if " " in token or token.startswith(("http://", "https://")):
        return False
    if token.startswith(REPO_ROOTS) or token.endswith((".md", ".json", ".cs")):
        return False
    return bool(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\[\])?(\.[A-Za-z_][A-Za-z0-9_]*(\[\])?)*", token))


def _collect_paths(obj: object, prefix: str, sink: set[str]) -> None:
    if isinstance(obj, dict):
        for key, value in obj.items():
            path = f"{prefix}.{key}" if prefix else key
            sink.add(path)
            _collect_paths(value, path, sink)
    elif isinstance(obj, list):
        child = prefix + "[]" if prefix else "[]"
        for item in obj:
            _collect_paths(item, child, sink)


def main() -> int:
    report = Report()
    check_target(report)
    check_frontmatter(report)
    check_skill_count(report)
    check_links_and_paths(report)
    check_excerpts(report)
    check_dashes_and_phrases(report)
    check_slices(report)
    check_eventhesis_fields(report)
    if report.errors:
        print(f"{len(report.errors)} build kit check(s) failed:", file=sys.stderr)
        for error in report.errors:
            print(error, file=sys.stderr)
        return 1
    print("OK: build kit checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
