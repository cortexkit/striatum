#!/usr/bin/env python3
"""Fail when our documents name something that the source no longer has.

The documents name the test or the function that proves a claim. When one is
renamed or deleted, nothing else notices, and the claim stands without proof.

A name is checked when it stands in backticks and has at least two underscores;
shorter ones are often ordinary words. A name of an enum's variant is written in
snake case on the wire, so `cold_scored` also counts as found in `ColdScored`.
Line numbers after a path are refused, because every edit above them makes them
wrong.
"""

import re
import sys
from pathlib import Path

DOCUMENTS = ("ARCHITECTURE.md", "README.md", "STRUCTURE.md", "docs")
SOURCES = ("crates", "scripts", "script", ".github")
SUFFIXES = {".rs", ".py", ".sh", ".sql", ".toml", ".yml", ".json"}
NAME = re.compile(r"`([a-z][a-z0-9]*(?:_[a-z0-9]+){2,})`")
PATH = re.compile(r"`((?:crates|docs|scripts|script|test-vectors)/[\w./-]+)(:\d[\d, -]*)?`")


def files(root, tops, suffixes):
    for top in tops:
        path = root / top
        found = path.rglob("*") if path.is_dir() else [path]
        yield from (file for file in found if file.is_file() and file.suffix in suffixes)


def words(root):
    found = set()
    for file in files(root, SOURCES, SUFFIXES):
        found.update(re.findall(r"\w+", file.read_text(errors="ignore")))
    return found


def scan(root):
    known = words(root)
    problems = []
    for document in sorted(files(root, DOCUMENTS, {".md"})):
        where = document.relative_to(root)
        for number, line in enumerate(document.read_text().splitlines(), 1):
            for name in NAME.findall(line):
                variant = "".join(part.capitalize() for part in name.split("_"))
                if name not in known and variant not in known:
                    problems.append(f"{where}:{number}: `{name}` is not in the source")
            for path, lines in PATH.findall(line):
                if not (root / path).exists():
                    problems.append(f"{where}:{number}: `{path}` does not exist")
                if lines:
                    problems.append(f"{where}:{number}: `{path}{lines}` names a line")
    return problems


if __name__ == "__main__":
    PROBLEMS = scan(Path(__file__).resolve().parents[1])
    print("\n".join(PROBLEMS) or "every name in the documents is in the source")
    sys.exit(bool(PROBLEMS))
