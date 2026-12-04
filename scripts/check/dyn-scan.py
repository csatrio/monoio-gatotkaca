#!/usr/bin/env python3
"""Counts the trait objects (the word `dyn` in code) per Rust file of the workspace.

Code lines count; plain `//` comments do not; in doc comments (`///`, `//!`) only text outside
backticks counts, so a doctest line counts and prose naming `Box<dyn ..>` in backticks does not.
Prints `<count> <path>` per file with at least one. Paths are relative to the repository root.
"""
import pathlib, re, sys

ROOT = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else ".").resolve()
SKIP_DIRS = {"target", ".git", "node_modules"}
WORD = re.compile(r"\bdyn\b")
TICKS = re.compile(r"`[^`]*`")


def count(path):
    n = 0
    in_block = False
    for line in path.read_text(errors="replace").splitlines():
        s = line.strip()
        if in_block:
            if "*/" in s:
                in_block = False
            continue
        if s.startswith("/*"):
            in_block = "*/" not in s
            continue
        if s.startswith("///") or s.startswith("//!"):
            n += len(WORD.findall(TICKS.sub("", s[3:])))
            continue
        if s.startswith("//"):
            continue
        code = line.split("//", 1)[0] if "//" in line and '"' not in line else line
        code = re.sub(r'"(?:[^"\\]|\\.)*"', '""', code)
        n += len(WORD.findall(code))
    return n


for p in sorted(ROOT.rglob("*.rs")):
    rel = p.relative_to(ROOT)
    if SKIP_DIRS & set(rel.parts):
        continue
    c = count(p)
    if c:
        print(f"{c} {rel}")
