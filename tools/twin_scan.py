#!/usr/bin/env python3
"""Find functions that probably say the same thing in two places.

A function added next to its feature often re-states a rule another module
already owns: the two bodies differ, the names differ, but the intent is the
same. Structural clone detectors miss that (the code is not textually similar)
and so do linters. What survives is the *intent*, so this compares intent:

1. every function's doc comment, signature and normalised body are embedded
   with a local embedding model,
2. pairs in different files are ranked by cosine similarity,
3. each pair is shown with its fan-in, because the copy is the one nobody
   calls.

Similarity only proposes. Before acting on a pair, confirm it mechanically: run
both functions over the same inputs and check they agree. Agreement means one
implementation should go; disagreement means the copy has already diverged,
which is a bug rather than a duplicate.

Requires a llama.cpp server serving an embedding model (`llama.service`,
127.0.0.1:8081, `--embeddings`), `rust-code-analysis-cli` on PATH, and numpy:

    .venv/bin/python tools/twin_scan.py                 # whole crate
    .venv/bin/python tools/twin_scan.py --top 30 --min-cos 0.85
    .venv/bin/python tools/twin_scan.py --changed-since main  # only new work

`--changed-since` restricts the *left* side of each pair to functions in files
git reports as changed, so a feature branch is checked against the whole tree
instead of re-reporting every old pair.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path

try:
    import numpy as np
except ImportError:  # pragma: no cover - operator-facing hint
    sys.exit(
        "twin_scan needs numpy; run it through the test environment "
        "(.venv/bin/python) or `uv run --with numpy python tools/twin_scan.py`"
    )

RCA = "rust-code-analysis-cli"
STRING_LITERAL = re.compile(r'"(?:[^"\\]|\\.)*"')
WHITESPACE = re.compile(r"\s+")
IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


@dataclass
class Function:
    name: str
    qualified: str
    file: Path
    start: int
    end: int
    text: str
    doc: str
    body_chars: int
    in_test_module: bool
    vector: np.ndarray | None = None


def run_inventory(root: Path) -> list[dict]:
    """One JSON object per analysed file, concatenated (not an array)."""
    completed = subprocess.run(
        [RCA, "-p", str(root), "-m", "-O", "json"],
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        sys.exit(f"{RCA} failed: {completed.stderr.strip()[:400]}")
    payload = completed.stdout
    decoder = json.JSONDecoder()
    items: list[dict] = []
    index = 0
    while index < len(payload):
        while index < len(payload) and payload[index] in " \t\r\n":
            index += 1
        if index >= len(payload):
            break
        item, index = decoder.raw_decode(payload, index)
        items.append(item)
    if not items:
        sys.exit(f"{RCA} analysed nothing under {root}")
    return items


def walk_spaces(space: dict, owners: list[str], out: list[tuple[dict, list[str]]]) -> None:
    for child in space.get("spaces", []):
        kind = child.get("kind")
        if kind == "function":
            out.append((child, list(owners)))
        elif kind in ("impl", "trait"):
            name = child.get("name") or ""
            walk_spaces(child, owners + [name.split("<", 1)[0].strip()], out)
        else:
            walk_spaces(child, owners, out)


def doc_and_signature(lines: list[str], start: int) -> tuple[str, str]:
    """Doc comment and `fn` line for the function starting at `start` (1-based)."""
    first = lines[start - 1]
    signature = first.strip()
    doc: list[str] = []
    index = start - 2
    # Attributes may sit between the doc comment and the signature.
    while index >= 0:
        text = lines[index].strip()
        if text.startswith("///"):
            doc.insert(0, text[3:].strip())
        elif text.startswith("#[") or text.startswith("#!["):
            pass
        else:
            break
        index -= 1
    return " ".join(doc), signature


def normalise(body: str, max_chars: int) -> str:
    """Keep the shape, drop the wording: literals and comments go away."""
    without_comments = []
    for line in body.splitlines():
        quote = line.count('"')
        hash_comment = line.find("//")
        if hash_comment >= 0 and quote % 2 == 0:
            line = line[:hash_comment]
        without_comments.append(line)
    text = STRING_LITERAL.sub('"…"', "\n".join(without_comments))
    text = WHITESPACE.sub(" ", text).strip()
    return text[:max_chars]


def collect(root: Path, max_chars: int, min_lines: int) -> list[Function]:
    functions: list[Function] = []
    seen_files: dict[Path, list[str]] = {}
    for item in run_inventory(root):
        path = Path(item["name"])
        lines = seen_files.get(path)
        if lines is None:
            if not path.is_file():
                continue
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
            seen_files[path] = lines
        test_marker = next(
            (i + 1 for i, line in enumerate(lines) if re.match(r"\s*#\[cfg\(test\)\]", line)),
            None,
        )
        found: list[tuple[dict, list[str]]] = []
        walk_spaces(item, [], found)
        for space, owners in found:
            name = space.get("name") or ""
            if not name or name == "<anonymous>":
                continue
            start, end = space.get("start_line"), space.get("end_line")
            if not start or not end or end - start + 1 < min_lines:
                continue
            doc, signature = doc_and_signature(lines, start)
            body = "\n".join(lines[start - 1 : end])
            normalised = normalise(body, max_chars)
            text = f"{doc}\n{signature}\n{normalised}".strip()
            functions.append(
                Function(
                    name=name,
                    qualified="::".join([*owners, name]) if owners else name,
                    file=path,
                    start=start,
                    end=end,
                    text=text,
                    doc=doc,
                    body_chars=len(normalised),
                    in_test_module=bool(test_marker and start >= test_marker),
                )
            )
    return functions


def embed(functions: list[Function], endpoint: str, model: str, batch: int) -> None:
    for offset in range(0, len(functions), batch):
        chunk = functions[offset : offset + batch]
        payload = json.dumps(
            {"model": model, "input": [f.text for f in chunk]}
        ).encode()
        request = urllib.request.Request(
            endpoint, data=payload, headers={"content-type": "application/json"}
        )
        try:
            with urllib.request.urlopen(request, timeout=300) as response:
                body = json.load(response)
        except urllib.error.HTTPError as error:
            detail = error.read().decode(errors="replace")[:400]
            sys.exit(f"embedding request failed ({error.code}): {detail}")
        except urllib.error.URLError as error:
            sys.exit(f"embedding endpoint unreachable at {endpoint}: {error.reason}")
        vectors = body.get("data") or []
        if len(vectors) != len(chunk):
            sys.exit(f"expected {len(chunk)} vectors, got {len(vectors)}")
        for function, item in zip(chunk, vectors):
            function.vector = np.asarray(item["embedding"], dtype=np.float32)
        done = min(offset + batch, len(functions))
        print(f"  embedded {done}/{len(functions)}", file=sys.stderr)


def fan_in(functions: list[Function]) -> dict[str, int]:
    """Mentions of each name outside the definition that owns it.

    One tokenising pass per file, then a per-name sum, so this stays linear in
    the source tree instead of once per function.
    """
    tokens = {
        path: Counter(IDENT.findall(path.read_text(encoding="utf-8", errors="replace")))
        for path in sorted({f.file for f in functions})
    }
    definitions: dict[str, set[Path]] = defaultdict(set)
    for function in functions:
        definitions[function.name].add(function.file)
    counts: dict[str, int] = {}
    for name, owners in definitions.items():
        total = sum(counter.get(name, 0) for counter in tokens.values())
        # Every definition mentions its own name once; anything else is a use.
        counts[name] = max(total - len(owners), 0)
    return counts


def changed_files(since: str) -> set[Path]:
    try:
        output = subprocess.run(
            ["git", "diff", "--name-only", since],
            capture_output=True,
            text=True,
            check=True,
        ).stdout
    except (subprocess.CalledProcessError, FileNotFoundError) as error:
        sys.exit(f"could not diff against {since}: {error}")
    return {Path(line.strip()) for line in output.splitlines() if line.strip()}


def top_pairs(
    functions: list[Function],
    same_file: bool,
    min_cos: float,
    limit: int,
    left_filter: set[Path] | None,
    unique: bool,
) -> list[tuple[float, Function, Function]]:
    matrix = np.vstack([f.vector for f in functions])
    norms = np.linalg.norm(matrix, axis=1, keepdims=True)
    matrix = matrix / np.where(norms == 0, 1, norms)
    scores = matrix @ matrix.T
    files = [f.file for f in functions]
    pairs: list[tuple[float, Function, Function]] = []
    for i in range(len(functions)):
        if left_filter is not None and files[i] not in left_filter:
            continue
        row = scores[i]
        candidates = np.where(row >= min_cos)[0]
        for j in candidates:
            if j <= i:
                continue
            if not same_file and files[i] == files[j]:
                continue
            pairs.append((float(row[j]), functions[i], functions[j]))
    pairs.sort(key=lambda item: -item[0])
    if unique:
        # One report per function: a clique of three identical wrappers would
        # otherwise fill the list with its pairs.
        chosen: list[tuple[float, Function, Function]] = []
        used: set[int] = set()
        for cosine, left, right in pairs:
            if id(left) in used or id(right) in used:
                continue
            used.update({id(left), id(right)})
            chosen.append((cosine, left, right))
            if len(chosen) >= limit:
                break
        return chosen
    return pairs[:limit]


def render(pairs: list[tuple[float, Function, Function]], counts: dict[str, int]) -> str:
    if not pairs:
        return "no pair above the similarity floor"
    lines = []
    for cosine, left, right in pairs:
        shared = sorted(
            set(IDENT.findall(left.doc)) & set(IDENT.findall(right.doc))
        )
        lines.append(
            f"\n{cosine:.3f}  fan-in {counts[left.name]} / {counts[right.name]}"
            f"  body {left.body_chars}/{right.body_chars} chars"
        )
        for side, function in (("L", left), ("R", right)):
            doc = function.doc[:110] if function.doc else "(no doc comment)"
            lines.append(
                f"  {side} {function.qualified:<40} {function.file}:{function.start}\n"
                f"    {doc}"
            )
        if shared:
            lines.append(f"    shared doc words: {', '.join(shared[:8])}")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument(
        "--root",
        type=Path,
        default=Path("crates/snowflake-emulator/src"),
        help="directory to scan (default: %(default)s)",
    )
    parser.add_argument(
        "--endpoint",
        default="http://127.0.0.1:8081/v1/embeddings",
        help="OpenAI-compatible embeddings endpoint (default: %(default)s)",
    )
    parser.add_argument(
        "--model", default="nomic-embed-text-v1.5.Q8_0", help="model name (default: %(default)s)"
    )
    parser.add_argument("--top", type=int, default=20, help="pairs to report (default: %(default)s)")
    parser.add_argument(
        "--min-cos", type=float, default=0.80, help="similarity floor (default: %(default)s)"
    )
    parser.add_argument("--batch", type=int, default=32, help="texts per request (default: 32)")
    parser.add_argument(
        "--min-lines", type=int, default=4, help="skip functions shorter than this (default: 4)"
    )
    parser.add_argument(
        "--max-chars", type=int, default=1200, help="body characters embedded (default: 1200)"
    )
    parser.add_argument(
        "--min-chars",
        type=int,
        default=180,
        help="skip functions with a shorter normalised body (default: 180)",
    )
    parser.add_argument(
        "--same-file", action="store_true", help="also compare functions in one file"
    )
    parser.add_argument(
        "--repeat",
        action="store_true",
        help="allow a function to appear in several pairs (default: each reported once)",
    )
    parser.add_argument(
        "--include-tests", action="store_true", help="include #[cfg(test)] functions"
    )
    parser.add_argument(
        "--changed-since",
        metavar="REV",
        help="restrict the left side of each pair to files changed since REV",
    )
    parser.add_argument("--json", type=Path, help="also write the pairs as JSON here")
    args = parser.parse_args()

    functions = collect(args.root, args.max_chars, args.min_lines)
    functions = [f for f in functions if f.body_chars >= args.min_chars]
    if not args.include_tests:
        functions = [f for f in functions if not f.in_test_module]
    if len(functions) < 2:
        sys.exit(f"found {len(functions)} functions under {args.root}; nothing to compare")

    print(f"embedding {len(functions)} functions via {args.model}", file=sys.stderr)
    embed(functions, args.endpoint, args.model, args.batch)

    left_filter = changed_files(args.changed_since) if args.changed_since else None
    counts = fan_in(functions)
    pairs = top_pairs(
        functions, args.same_file, args.min_cos, args.top, left_filter, not args.repeat
    )

    print(f"{len(functions)} functions, {len(pairs)} pairs at >= {args.min_cos}", file=sys.stderr)
    print(render(pairs, counts))

    if args.json:
        args.json.write_text(
            json.dumps(
                [
                    {
                        "cosine": cosine,
                        "left": {
                            "function": left.qualified,
                            "file": str(left.file),
                            "line": left.start,
                            "doc": left.doc,
                            "fan_in": counts[left.name],
                        },
                        "right": {
                            "function": right.qualified,
                            "file": str(right.file),
                            "line": right.start,
                            "doc": right.doc,
                            "fan_in": counts[right.name],
                        },
                    }
                    for cosine, left, right in pairs
                ],
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
