---
name: twin-scan
description: Find functions in this repository that restate a rule another module already owns — missed reuse of business logic, where the copy is not textually similar so clone detectors and linters miss it. Runs `tools/twin_scan.py` (local embedding model + cosine over every function) and reports cross-file pairs with fan-in. Use when adding a feature that may duplicate an existing rule, when consolidating shared helpers, when a defect was fixed in one place and may exist in a copy, or when asked to find duplicate/parallel logic.
license: MIT
compatibility: Needs llama.service (local embeddings on 127.0.0.1:8081), rust-code-analysis-cli, numpy in .venv; `make twins` handles all three.
---

# Twin scan (missed reuse of business logic)

A function written next to its feature often re-states a rule that already has a
home. The two bodies differ, the names differ, nothing is textually similar — so
`jscpd`-style clone detection and every linter miss it. What survives is the
**intent**, so this compares intent: each function's doc comment, signature and
normalised body is embedded, and cross-file pairs are ranked by cosine.

## The command

```bash
make twins                          # whole crate, top 20 pairs at cosine >= 0.80
make twins TWINS_ARGS="--top 40 --min-cos 0.86"
make twins TWINS_ARGS="--changed-since main"   # only new work, PR-time mode
```

`--changed-since REV` restricts the left side of every pair to files git reports
as changed, which is the "I just added this feature, did I miss an existing
rule?" question. Without it the scan re-reports every historical pair.

Measured on this repository: 1,858 functions (after filtering) in ~9 s.

## Reading the output

```
0.999  fan-in 2 / 2  body 550/564 chars
  L CatalogStore::create_table_from_batches  src/catalog/mod.rs:2404
    (no doc comment)
  R TempStore::create_table_from_batches     src/catalog/temp.rs:115
```

- **fan-in** is textual mentions outside the definition. The *copy* is usually
  the side nobody calls; the original is the one with callers.
- **body N/M chars** — equal sizes plus cosine 1.000 means byte-identical, and
  one copy should simply be deleted.
- A pair of `TempStore::*` / `CatalogStore::*` methods is often deliberate
  (temp tables and persistent tables are parallel by design). Check before
  touching them.

## Confirm before acting — similarity only proposes

1. **Read both** and diff them. Byte-identical → delete one, import the other.
2. **Different bodies, same intent** → run both over the same inputs and check
   they agree. Agreement means one implementation; disagreement means the copy
   has already diverged, which is a bug rather than a duplicate. Signatures that
   cannot agree (e.g. `Result<usize, _>` vs `Option<usize>`) are the finding.
3. **One pair is usually one of several.** The default reports each function at
   most once, which hides siblings: a duplicated trio reports as one pair. Rerun
   `make twins TWINS_ARGS="--repeat --min-cos 0.95"` before assuming a function
   has a single twin, and grep the name for other copies.

## Where a duplicate should live

Pick the module named for the *concern*, not the module that happens to be
nearest the caller. Importers are then pointed at the owner (this is how
`engine::query_names` became the single home of `projection_names`), and any
module whose name does not describe the rule is not the owner.

## Traps

1. **The embedding server must be running**: `systemctl --user start llama`. The
   model id has no `.gguf` (`nomic-embed-text-v1.5.Q8_0`); `llama.service` sets
   `--embeddings --pooling mean --batch-size 4096 --ubatch-size 4096`. Without
   the batch flags, any input over 512 tokens fails with HTTP 500
   (`increase the physical batch size`).
2. **numpy comes from the connector environment**, so the tool needs
   `.venv/bin/python` (or `make setup-python` once per checkout).
3. **Bodies under `--min-chars 180` are skipped**, which is what removes
   one-line delegating wrappers that are all cosine 1.000 with each other.
4. **`#[cfg(test)]` functions are excluded by default**; `--include-tests` adds
   them.
5. **fan-in is textual**, so common names (`new`, `parse`, `write`) are inflated
   by unrelated mentions. Treat fan-in as a hint, not a count.
6. **`rust-code-analysis-cli` streams one JSON object per file**; the tool parses
   the stream, so do not pipe it through `jq -s` yourself.
7. **This is a dev tool, not a gate.** Do not wire it into CI: the precision at
   the top of the list is good, but the tail is noise, and a failing build on a
   cosine is not actionable.
