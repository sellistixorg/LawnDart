#!/usr/bin/env python3
"""Fail when the skipped-test tables name a missing test or an unknown reason.

The tables live in docs/packages/eventsourcing-testing.md under
"Skipped tests by store". A reason must appear verbatim in a SkipUnless
call. A class.method must be declared in the contract suite source.
A line "Class skips nothing." must name a class that exists.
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


def source_text() -> str:
    parts = []
    for root in SOURCE_ROOTS:
        for path in root.rglob("*.cs"):
            parts.append(path.read_text(encoding="utf-8"))
    return "\n".join(parts)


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
    source = source_text()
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
            if not re.search(rf"\bclass\s+{re.escape(class_name)}\b", source):
                errors.append(f"no class {class_name}")
            if not re.search(rf"\b{re.escape(method_name)}\s*\(", source):
                errors.append(f"no method {method_name}")
            if reason not in source:
                errors.append(f"reason is not in a SkipUnless call: {reason}")
        match = re.fullmatch(r"`?([A-Za-z0-9_]+)`? skips nothing\.", line)
        if match:
            nothing += 1
            class_name = match.group(1)
            if not re.search(rf"\bclass\s+{re.escape(class_name)}\b", source):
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
