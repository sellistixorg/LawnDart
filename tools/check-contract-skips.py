#!/usr/bin/env python3
"""Fail when the skipped-test tables name a missing test or an unknown reason.

The tables live in docs/packages/eventsourcing-testing.md under
"Skipped tests by store". A reason must appear verbatim inside a
SkipUnless or ContractSkip.Unless call, not merely somewhere in the
source. A class.method must be declared on that class, not only as a
method of the same name on another type. A line "Class skips nothing."
must name a class that exists.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / "docs" / "packages" / "eventsourcing-testing.md"
SOURCE_ROOTS = [
    ROOT / "src" / "LawnDart.EventSourcing.Testing",
    ROOT / "tests" / "LawnDart.Backends.Contract.Tests",
]

HEADING = "## Skipped tests by store"


def source_files() -> list[str]:
    parts = []
    for root in SOURCE_ROOTS:
        for path in root.rglob("*.cs"):
            parts.append(path.read_text(encoding="utf-8"))
    return parts


def class_bodies(files: list[str]) -> tuple[dict[str, str], dict[str, list[str]]]:
    bodies: dict[str, list[str]] = {}
    bases: dict[str, list[str]] = {}
    for source in files:
        for match in re.finditer(r"\bclass\s+([A-Za-z0-9_]+)([^\\{]*)\{", source):
            name = match.group(1)
            header = match.group(2)
            base_names = []
            if ":" in header:
                first = header.split(":", 1)[1].split(",")[0]
                base = first.strip().split("<", 1)[0].split(".")[-1].strip()
                if base:
                    base_names.append(base)
            bases[name] = base_names
            brace = match.end() - 1
            depth = 0
            end = None
            for index in range(brace, len(source)):
                char = source[index]
                if char == "{":
                    depth += 1
                elif char == "}":
                    depth -= 1
                    if depth == 0:
                        end = index + 1
                        break
            if end is None:
                continue
            bodies.setdefault(name, []).append(source[brace:end])
    return {name: "\n".join(chunks) for name, chunks in bodies.items()}, bases


def declares_method(class_name: str, method_name: str, bodies: dict[str, str], bases: dict[str, list[str]], seen: set[str] | None = None) -> bool:
    seen = set() if seen is None else seen
    if class_name in seen:
        return False
    seen.add(class_name)
    body = bodies.get(class_name, "")
    if re.search(rf"(?<!\.)\b{re.escape(method_name)}\s*\(", body):
        return True
    return any(declares_method(base, method_name, bodies, bases, seen) for base in bases.get(class_name, []))


def call_text(source: str, open_paren: int) -> str:
    depth = 0
    in_string = False
    escaped = False
    for index in range(open_paren, len(source)):
        char = source[index]
        if in_string:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                in_string = False
            continue
        if char == '"':
            in_string = True
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return source[open_paren : index + 1]
    return ""


def skip_reasons(source: str) -> set[str]:
    reasons = set()
    for needle in ("SkipUnless(", "ContractSkip.Unless("):
        start = 0
        while True:
            found = source.find(needle, start)
            if found < 0:
                break
            open_paren = found + len(needle) - 1
            text = call_text(source, open_paren)
            reasons.update(re.findall(r'"((?:\\.|[^"\\])*)"', text))
            start = found + len(needle)
    return reasons


def section(text: str) -> str:
    start = text.find(HEADING)
    if start < 0:
        raise SystemExit(f"{DOC} has no '{HEADING}' section")
    rest = text[start + len(HEADING) :]
    nxt = rest.find("\n## ")
    return rest if nxt < 0 else rest[:nxt]


def main() -> int:
    doc = DOC.read_text(encoding="utf-8")
    body = section(doc)
    files = source_files()
    source = "\n".join(files)
    bodies, bases = class_bodies(files)
    reasons = skip_reasons(source)
    errors = []
    rows = 0
    nothing = 0

    for raw in body.splitlines():
        line = raw.strip()
        if line.startswith("| ") and not line.startswith("| Test") and not set(line) <= set("|-: "):
            cells = [cell.strip().strip("`") for cell in line.strip("|").split("|")]
            if len(cells) < 3:
                errors.append(f"row has {len(cells)} cells: {line}")
                continue
            test, _capability, reason = cells[0], cells[1], cells[2]
            rows += 1
            if "." not in test:
                errors.append(f"test is not Class.Method: {test}")
                continue
            class_name, method_name = test.split(".", 1)
            if class_name not in bodies:
                errors.append(f"no class {class_name}")
            elif not declares_method(class_name, method_name, bodies, bases):
                errors.append(f"{method_name} is not declared on {class_name}")
            if reason not in reasons:
                errors.append(f"reason is not in a SkipUnless call: {reason}")
        match = re.fullmatch(r"`?([A-Za-z0-9_]+)`? skips nothing\.", line)
        if match:
            nothing += 1
            class_name = match.group(1)
            if class_name not in bodies:
                errors.append(f"no class {class_name}")

    if rows == 0:
        errors.append("the section has no skip rows")
    if nothing == 0:
        errors.append("the section names no class that skips nothing")

    if errors:
        print("contract skip doc check failed:", file=sys.stderr)
        for error in errors:
            print(f"- {error}", file=sys.stderr)
        return 1

    print(f"OK: {rows} skip rows, {nothing} classes that skip nothing")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
