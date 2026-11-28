# Working in this repository

## Tests: Rust or Python

**Run the Rust suite as `make test` (cargo-nextest).**
`make test-python` is the connector suite (pytest-xdist). The Rust suite is a
single integration binary (`crates/snowflake-emulator/tests/it/main.rs` + one
module per topic), so the two Rust runners are within noise of each other;
nextest stays the default for its process-per-test isolation — a hard crash costs
one test rather than the run — and `cargo test --all-targets` remains the
plain-runner reference (no doctests to lose: every fence in the source is tagged
`sql`). Cargo cannot be pointed at nextest for `cargo test` itself — a
`[alias] test` is shadowed by the built-in and only earns a warning on every
invocation — so the make targets are the default, and `make setup-nextest` covers
a fresh machine. Plain `pytest` picks `-n auto`, which oversubscribes above a
handful of cores.

The suite is one binary rather than one per topic file because the split cost
more than it bought: each test binary embeds the library and DataFusion's debug
info, so a `src/` change that invalidates the library rebuilds and relinks every
target. What the split bought was containment — a compile error in one topic file
left the other topics runnable, and an abort under `cargo test` took one file's
tests rather than the suite. Both are now the accepted cost. The measurements
behind that choice are in the commit that merged the topic files.

The build links with **mold** (`.cargo/config.toml`): the test binary embeds the
library and DataFusion's debug info, so every `src/` change relinks it. The mold
switch itself costs one full rebuild. Cargo keys artifacts on `rustflags`, so a
checkout that already had a `target/` rebuilds once after pulling this.

The crate is left at `opt-level = 0` and `.cargo/config.toml` raises the test
stack instead: `RUST_MIN_STACK = 4 MiB` through cargo's `[env]`, which
`make test`, a bare `cargo test` and `cargo run` all inherit (see `Cargo.toml`'s
dev profile and the README's Tests section). The value is not `force`d, so
`RUST_MIN_STACK=1048576 make test` overrides it: a failure at 1 MiB there is a
statement chain that grew, not the machine.

Two suites cover the emulator, and they answer different questions. Put a test
where it can fail for the right reason.

**`crates/snowflake-emulator/tests/it/` + unit tests in `src/` (Rust, in-process).**
The `tests/it/*.rs` files are modules of one binary, so they reach the shared
harness as `crate::common` and must be declared in `tests/it/main.rs`.
They call `Engine::execute` directly — no HTTP, no client crate — so a case costs
about a millisecond. This is where SQL behaviour belongs:

- Function/datatype semantics (`SELECT …` → value, NULL rules, error text).
- Query syntax and its rewrites: `TOP`/`FETCH`, `* ILIKE`/`EXCLUDE`/`REPLACE`/
  `RENAME`, `ORDER BY ALL`, `SAMPLE`, `CONNECT BY`, `PIVOT`/`UNPIVOT`, `ASOF JOIN`,
  Time Travel, `CHANGES`, `MATCH_RECOGNIZE`, `RESAMPLE`, views, semantic views.
- DDL/DML scenarios that need no driver: CTAS/CLONE, defaults, `AUTOINCREMENT`,
  `INFORMATION_SCHEMA` contents, stage relations, `COPY INTO` payloads
  (`tests/it/stage.rs` plays the driver's part by copying files itself).
- Anything table-driven: a new expected value is one line in a `&[(&str, &str)]`
  table (`tests/it/functions.rs`, `tests/it/scenarios.rs`).

One case in the suite is deliberately slow:
`time_travel_offset_counts_seconds_back` waits a second, because `OFFSET` is
expressed in whole seconds.

**`tests/connector/` (Python, real `snowflake-connector-python` over HTTP).**
This is the only place the client half of the wire is exercised, so it is reserved
for what the Rust tests structurally cannot see:

- `cursor.description`: wire types, precision/scale, Arrow schemas. The driver
  parses each value string against the declared type, so a mismatch
  (`AVG` scale, text in a numeric column, `TIMESTAMP_LTZ` vs `_NTZ`) is invisible
  in-process.
- Bind parameter shapes (positional, named, `executemany`, driver-side encodings).
- Session behaviour: `ALTER SESSION` parameters, `TIMEZONE`,
  `TIMESTAMP_TYPE_MAPPING`, login/logout, temporary-table isolation between
  sessions (needs two real sessions).
- Error mapping: engine error → driver exception with `errno`/`sqlstate`/message.
- File transfer through the driver: `PUT`/`GET`/`LIST`/`REMOVE`.
- Arrow result retrieval (`fetch_arrow_all`).

`pyproject.toml` sets `addopts = "-n auto"`, so a bare `python -m pytest` from the
repository root is parallel too — no flag to remember; `-n 0` is the serial
opt-out. `auto` is the per-core ceiling, not the optimum, because every worker
pays the connector's login, so `make test-python` pins half the cores clamped to
4..16. `make setup-python` once per checkout creates the environment. Do not add a
pure `SELECT … == value` case here — it belongs in Rust, and
`tests/it/functions.rs` shows the shape.

The Python environment is managed by uv: `pyproject.toml` (dev group) and the
committed `uv.lock` pin it. Add a dependency with `uv add --dev <package>` and
commit the lock file, rather than installing into the venv by hand. Each worktree
gets its own `.venv` via `make setup-python` — that is cheap (uv hardlinks its
cache) and never copy one, because copied console scripts keep the old
interpreter path.

Neither suite uses a Snowflake client crate on the Rust side, deliberately: a
crate would test its own assumptions about the real service, not our emulator.
If more of the HTTP layer needs Rust coverage, drive `routes::router(state)` with
`tower::oneshot` (already a dev-dependency) — that tests *our* encoding at about
0.2 ms per request without a client.

## Parallel lanes: the worktree pool

A worktree created on the fly starts with an empty `target/`, so its first
`make test` compiles DataFusion and links the integration test binary. Editing
inline in the shared checkout instead avoids that build but lets two lanes
collide in one working tree — which has already cost a `git add -A` that swept
another lane's uncommitted files into a commit, and a commit that landed on a
branch another lane had checked out.

So there is a fixed pool, `tools/lane.sh`, with `$LANES` slots (default 2) under
`$(dirname repo)/$(basename repo)-lanes/lane-N`, each on branch `lane/N` with a
warm `target/` and `.venv`:

```bash
tools/lane.sh list                 # slot, branch, HEAD, dirty, size, holder
tools/lane.sh acquire --name t196  # claim a free slot, reset it to main
#   LANE_SLOT=/home/…/lane-1  LANE_BRANCH=lane/1  LANE_CLAIM=…
cd $LANE_SLOT && …                 # work, commit, `make test` there
tools/lane.sh release 1            # warns about commits not in main
```

A slot is claimed by an atomic `mkdir` under `.claims/`, so two lanes cannot
take the same one; `acquire` resets the slot to `main` and refuses a dirty tree
unless `--force` is given. `tools/lane.sh setup` creates missing slots and warms
them — the only time the first build is paid again. It warms **one slot at a
time**: two full builds in parallel have exhausted this machine's memory (OOM
kills, both slots half-built), and the failure looks like a slow build rather
than a killed one.

A slot is warm *for the commit it was built at*: `acquire` resets it to `main`,
so after `main` moves the first build in each slot relinks whatever those commits
touched. That is the same work the main checkout would do; it is not a per-lane
tax, but a slot that sits unused through a busy day starts its next claim a
little cold, and `tools/lane.sh setup` before a long stretch of lane work shaves
it back down.

Rules that keep the pool honest:

- **One lane per slot.** Never `git switch` inside a tree you do not hold; that
  is how a branch moved under a lane.
- **The main checkout is for merging, not for a second lane.** Run `make test`
  there after a merge to confirm the merged result; both are warm, so it is a
  relink.
- **Stage explicit paths, never `git add -A`.** A slot can still hold a previous
  lane's leftovers; a stray scratch test file in a tracked tree breaks
  `make test` for whoever builds next.
- **A lane that changed the toolchain configuration invalidates every slot.**
  Cargo keys artifacts on `rustflags`, so after a `.cargo/config.toml` change
  each slot rebuilds once — run `tools/lane.sh setup` again to pay it up front
  rather than inside a lane's first turn.
- **Watch disk.** A warm slot holds a full `target/`, most of it
  `target/debug/build`. Setting `CARGO_INCREMENTAL=0` in a slot saves a few GB
  and costs little when the edit is a one-file change followed by a full relink.

## When a test earns its place

- One test per behaviour, at the layer that can observe it. A case that only
  restates a rewrite's mechanics after an end-to-end case covers the same input is
  noise.
- Prefer a table entry over a new function for a new expected value.
- A failure must say which statement and which expectation broke; the shared
  `check`/`replay` helpers in `tests/it/common` do that already.
- Timing-sensitive tests are the exception: there is exactly one, and its comment
  says so.

## What a comment, a doc and a commit message are each for

`make docs-lint` (part of `make check`) enforces this, so it is a rule rather
than a preference.

A **comment** says what is true now: an invariant the code cannot express
("keys are acquired in sorted order, so two statements cannot deadlock"), a
Snowflake rule the next reader would otherwise re-derive wrongly, or why an
obvious-looking alternative is wrong. It does not say what was true when the
work was done.

A **doc** in `docs/` says what the emulator answers today and where it differs
from Snowflake, with the doc page named. It does not say which phase shipped,
how long it took, or which line a function sat on. `file:line` pointers rot on
every commit; a symbol name does not, and the lint checks that a name the prose
mentions still exists.

A **commit message** carries the provenance: the measurement that chose a shape,
the defect that prompted a fix, what the previous implementation did. It is
dated by construction and nothing later claims it is still current.

`docs-lint` fails on a source-line reference (`path:1234`), a build/test timing or count, a
test count, a stale dependency path, a comment that narrates a previous
implementation, and a backticked symbol that no longer exists. A line that must
keep one of those patterns carries `docs-lint: allow` on the same line, so every
exception is greppable.
