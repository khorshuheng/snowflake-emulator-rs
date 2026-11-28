#!/usr/bin/env python3
"""Fail on prose that records a fact with an expiry date.

A comment or a document earns its place by saying what is true *now*: an
invariant ("keys are acquired in sorted order, so two statements cannot
deadlock"), a Snowflake rule, a deliberate difference. It does not earn its place
by saying what was true when the work was done -- a build time, a test count,
which phase shipped, which line a function sat on, what the previous
implementation did. Those are decision provenance, and they belong to the commit
message that landed the decision, where nothing later claims they are still
current.

The rules below make that mechanical. A line that genuinely must keep the pattern
-- usually a quote of Snowflake's own wording -- carries `docs-lint: allow` on
the same line, so every exception is greppable.

Run through `make docs-lint`; `make check` includes it.
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

# `vendor/` is a submodule (one entry in `git ls-files`), so a third party's prose
# never reaches the scanner.
PROSE = re.compile(r"^(README\.md|AGENTS\.md|docs/[^/]+\.md)$")
CONFIG = re.compile(r"^(Makefile|Cargo\.toml|\.cargo/[^/]+\.toml|pyproject\.toml)$")
CODE = re.compile(r"^(crates/.*\.rs|tests/.*\.py)$")

ALLOW = "docs-lint: allow"

# A measurement of *Snowflake* is a citation, like a docs page: the account does
# not move. A measurement of *this repository* -- a build, a test run, a suite --
# describes a tree that has since changed, so it belongs to the commit that took
# it. The two are told apart by a build cue on the same line.
NUMBER = (
    r"(?:~\s?\d+(?:\.\d+)?\s?(?:s|ms|min|m|GB|MB|MiB|GiB)\b"
    r"|\b\d+\s?m\s?\d+\s?s\b"
    r"|\b\d+(?:–|-)\d+\s?(?:s|d)\b"
    r"|\b\d+(?:\.\d+)?e\d+\b"
    r"|\b\d{2,}\s+(?:tests|passed)\b"
    r"|\b½ d\b)"
)
BUILD_CUE = (
    r"(?i)\b(?:make|cargo|pytest|nextest|build|rebuild|relink|relink|compile"
    r"|suite|workers?|cores?|targets?|test binary|tests|passed|login|checkout"
    r"|slot)\b"
)

# (id, pattern, scopes, advice, requires)
RULES = [
    (
        "line-ref",
        re.compile(r"[\w./-]+\.(?:rs|py|toml|md):\d+"),
        {"prose"},
        "name the symbol, not the line: `str_udf::udfs`, not `str_udf.rs:1202`",
        None,
    ),
    (
        "stale-path",
        re.compile(r"cargo/registry|\$CARGO_HOME/registry"),
        {"prose"},
        "the build reads `vendor/`, so a registry path is already wrong",
        None,
    ),
    (
        "self-measurement",
        re.compile(NUMBER),
        {"prose", "config", "comment"},
        "a timing, size, count or estimate of this repository rots on the next "
        "change: say it in the commit message",
        re.compile(BUILD_CUE),
    ),
    (
        "approximation",
        re.compile(r"~\s?\d+(?:\.\d+)?e\d+\b|\b\d+(?:\.\d+)?e\d+ deep\b"),
        {"comment"},
        "an order-of-magnitude of a replaced algorithm is unverifiable: state the "
        "bound the current one relies on",
        None,
    ),
    (
        "history",
        re.compile(
            r"(?i)\b(?:used to|previously|formerly|the old implementation"
            r"|before this change|before this field|after this change|this commit)\b"
        ),
        {"comment"},
        "state the current rule, not what the code did before",
        None,
    ),
]

# A backticked Rust path or multi-word type name must still exist, or the prose
# has drifted from the code. A bare lowercase word is as likely a SQL function and
# a single-word capital (`ARRAY`, `MAP`) a SQL type, so neither is checked;
# `docs_symbols_allow.txt` lists the third-party names that are neither ours to
# rename nor readable from a tracked tree.
PATH = re.compile(r"`((?:[a-z][a-z0-9_]*::)+)([A-Za-z_][A-Za-z0-9_]*)`")
MULTI_CAMEL = re.compile(r"`([A-Z][a-z0-9]+(?:[A-Z][a-z0-9]+)+)`")

ALLOW_FILE = Path(__file__).with_name("docs_symbols_allow.txt")


class Crate:
    """Identifiers and module names of the tracked Rust sources."""

    def __init__(self, files: list[str]) -> None:
        self.names: set[str] = set()
        self.modules: set[str] = set()
        bodies = []
        for path in files:
            if not (path.startswith("crates/") and path.endswith(".rs")):
                continue
            body = Path(path).read_text(encoding="utf-8", errors="replace")
            bodies.append(body)
            self.names.update(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", body))
            self.modules.add(Path(path).stem)
        self.modules.update(
            re.findall(r"^\s*(?:pub )?mod ([a-z0-9_]+);", "\n".join(bodies), re.M)
        )


def tracked() -> list[str]:
    out = subprocess.run(
        ["git", "ls-files", "-z"], capture_output=True, text=True, check=True
    ).stdout
    return [path for path in out.split("\0") if path]


def is_comment(path: str, line: str) -> bool:
    stripped = line.lstrip()
    return stripped.startswith("//") if path.endswith(".rs") else stripped.startswith("#")


def allowed_names() -> set[str]:
    if not ALLOW_FILE.exists():
        return set()
    return {
        line.strip()
        for line in ALLOW_FILE.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.startswith("#")
    }


def kind_of(path: str) -> str | None:
    for kind, pattern in (("prose", PROSE), ("config", CONFIG), ("code", CODE)):
        if pattern.match(path):
            return kind
    return None


def scope_of(kind: str) -> set[str]:
    # A prose file is read whole; in a source file only the comments are prose.
    return {"prose", "config", "comment"} if kind == "prose" else (
        {"config"} if kind == "config" else {"comment"}
    )


def symbol_findings(
    line: str, crate: Crate, allow: set[str]
) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for prefix, name in PATH.findall(line):
        segments = prefix.split("::")[:-1]
        if segments[0] not in crate.modules:
            # A foreign crate (`chrono::`), a primitive (`f32::MAX`) or a
            # placeholder (`expr::`) -- not ours to check.
            continue
        unknown = next((s for s in segments if s not in crate.modules), None)
        if unknown:
            out.append(("missing-symbol", f"`{unknown}` is not a module of the crate"))
        elif name not in crate.names:
            out.append(("missing-symbol", f"`{prefix}{name}` is not in the crate"))
    for name in MULTI_CAMEL.findall(line):
        if name not in crate.names and name not in allow:
            out.append(
                (
                    "missing-symbol",
                    f"`{name}` is not in the crate: fix the prose or add it to "
                    "tools/docs_symbols_allow.txt",
                )
            )
    return out


def main() -> int:
    files = tracked()
    crate = Crate(files)
    allow = allowed_names()
    findings: list[tuple[str, int, str, str]] = []

    for path in files:
        kind = kind_of(path)
        if kind is None:
            continue
        try:
            text = Path(path).read_text(encoding="utf-8")
        except (UnicodeDecodeError, FileNotFoundError):
            continue
        scopes = scope_of(kind)
        for number, line in enumerate(text.splitlines(), 1):
            if ALLOW in line or (kind == "code" and not is_comment(path, line)):
                continue
            for rule, pattern, applies, advice, requires in RULES:
                if not (applies & scopes) or not pattern.search(line):
                    continue
                if requires is not None and not requires.search(line):
                    continue
                findings.append((path, number, rule, advice))
            if kind == "prose":
                for rule, advice in symbol_findings(line, crate, allow):
                    findings.append((path, number, rule, advice))

    for path, number, rule, advice in findings:
        print(f"{path}:{number}: {rule}: {advice}")
    if findings:
        print(
            f"\ndocs-lint: {len(findings)} finding(s). Prose that states an "
            "expiring fact belongs in the commit message instead."
        )
        return 1
    print("docs-lint: no expiry-dated prose")
    return 0


if __name__ == "__main__":
    sys.exit(main())
