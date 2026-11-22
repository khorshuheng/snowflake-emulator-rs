# Working in this repository

## Tests: Rust or Python

**Run the Rust suite as `make test` (cargo-nextest), never as `cargo test`.**
`make test-python` is the connector suite (pytest-xdist). `make test` schedules
individual tests across the sixteen integration binaries; `cargo test` runs one
binary after another and pays each one's slowest test in turn, ~8 s against ~4 s
for the same result. Cargo cannot be pointed at nextest for `cargo test` itself —
a `[alias] test` is shadowed by the built-in and only earns a warning on every
invocation — so the make targets are the default, and `make setup-nextest` covers
a fresh machine. Plain `pytest` picks `-n auto`, which oversubscribes above a
handful of cores.

The build links with **mold** (`.cargo/config.toml`): each of the sixteen
integration test binaries embeds the library plus DataFusion's debug info, so a
one-file change relinks sixteen of them. Measured on a 32-core checkout with the
lane pool busy, one touched source file: 3 m 09 s with the default GNU ld against
45 s with mold on the tree that measurement was taken on, but the same edit now
costs ~1 m 16 s end to end — the crate is unoptimized (see below), so what is left
is one `rustc` pass plus the links. The mold switch itself costs one full rebuild,
~8 min. Cargo keys artifacts on `rustflags`, so a checkout that already had a
`target/` rebuilds once after pulling this.

`cargo test` also used to abort on the default 2 MiB test stack. The crate is now
left at `opt-level = 0` and `.cargo/config.toml` raises the stack instead:
`RUST_MIN_STACK = 4 MiB` through cargo's `[env]`, which `make test`, a bare
`cargo test` and `cargo run` all inherit (see `Cargo.toml`'s dev profile and the
README's Tests section). Measured, one touched source file: `make test` green in
1 m 16 s against 3 m 15 s at `opt-level = 1`, 2 m 07 CPU against 12 m 49 CPU, and
the suite 1 s slower. The 4 MiB stack is the same margin `opt-level = 1` gave, for
nothing. Because the value is not `force`d, `RUST_MIN_STACK=1048576 make test`
still overrides it — the suite overflows there and is green at 2 MiB, so a
failure at 1 MiB is a statement chain that grew, not the machine.

Two suites cover the emulator, and they answer different questions. Put a test
where it can fail for the right reason.

**`crates/snowflake-emulator/tests/` + unit tests in `src/` (Rust, in-process).**
They call `Engine::execute` directly — no HTTP, no client crate — so a case costs
about a millisecond. This is where SQL behaviour belongs:

- Function/datatype semantics (`SELECT …` → value, NULL rules, error text).
- Query syntax and its rewrites: `TOP`/`FETCH`, `* ILIKE`/`EXCLUDE`/`REPLACE`/
  `RENAME`, `ORDER BY ALL`, `SAMPLE`, `CONNECT BY`, `PIVOT`/`UNPIVOT`, `ASOF JOIN`,
  Time Travel, `CHANGES`, `MATCH_RECOGNIZE`, `RESAMPLE`, views, semantic views.
- DDL/DML scenarios that need no driver: CTAS/CLONE, defaults, `AUTOINCREMENT`,
  `INFORMATION_SCHEMA` contents, stage relations, `COPY INTO` payloads
  (`tests/stage.rs` plays the driver's part by copying files itself).
- Anything table-driven: a new expected value is one line in a `&[(&str, &str)]`
  table (`tests/functions.rs`, `tests/scenarios.rs`).

Measured: the whole Rust suite is ~1015 tests, ~4 s under `cargo-nextest` (`make test`)
and ~8 s under plain `cargo test --all-targets`, one test excluded
(`time_travel_offset_counts_seconds_back` deliberately waits a second because
`OFFSET` is expressed in whole seconds).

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

Measured: 251 tests, ~15 s serially and ~3.0 s under `pytest-xdist` at 16 workers
(one emulator per worker). `pyproject.toml` sets `addopts = "-n auto"`, so a bare
`python -m pytest` from the repository root is parallel too — no flag to remember;
`-n 0` is the serial opt-out. `auto` is the per-core ceiling, not the optimum (on
32 cores it measures 3.9-4.7 s against 3.0-3.2 s at 8-16 workers, because every
worker pays the connector's ~300 ms login), so `make test-python` pins half the
cores clamped to 4..16. `make setup-python` once per checkout creates the
environment. Do not add a pure
`SELECT … == value` case here — it belongs in Rust, and `tests/functions.rs` shows
the shape.

The Python environment is managed by uv: `pyproject.toml` (dev group) and the
committed `uv.lock` pin it. Add a dependency with `uv add --dev <package>` and
commit the lock file, rather than installing into the venv by hand. Each worktree
gets its own `.venv` via `make setup-python` — that is cheap (uv hardlinks its
cache, ~2 MB) and never copy one, because copied console scripts keep the old
interpreter path.

Neither suite uses a Snowflake client crate on the Rust side, deliberately: a
crate would test its own assumptions about the real service, not our emulator.
If more of the HTTP layer needs Rust coverage, drive `routes::router(state)` with
`tower::oneshot` (already a dev-dependency) — that tests *our* encoding at about
0.2 ms per request without a client.

## Parallel lanes: the worktree pool

A worktree created on the fly starts with an empty `target/`, so its first
`make test` compiles DataFusion and links sixteen integration test binaries: ~8
minutes and ~110 GB. Editing inline in the shared checkout instead avoids that
build but lets two lanes collide in one working tree - which has already cost a
`git add -A` that swept another lane's uncommitted files into a commit, and a
commit that landed on a branch another lane had checked out.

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
them - the only time the ~8 min build is paid again. It warms **one slot at a
time**: two full builds in parallel exhausted this machine's 62 GB (three OOM
kills, both slots half-built), and the failure looks like a slow build rather
than a killed one.

Measured in a warm slot (`lane-2`, this machine): `make test` with nothing
changed is 5 s; one touched source file is 30 s, because the sixteen test
binaries relink. A fresh worktree pays ~8 min and ~23 GB for the same first
build (a slot's `target/` is ~23 GB, not the main checkout's ~110 GB, which
still holds artifacts from before mold).

A slot is warm *for the commit it was built at*: `acquire` resets it to `main`,
so after `main` moves the first build in each slot relinks whatever those commits
touched - measured 3 m 46 s for a slot that had sat three commits behind, at the
`-j 12` warming cap. That is the same work the main checkout would do; it is not
a per-lane tax, but a pool slot that sits unused through a busy day starts each
claim a little cold, and `tools/lane.sh setup` before a long stretch of lane work
shaves it back down.

Rules that keep the pool honest:

- **One lane per slot.** Never `git switch` inside a tree you do not hold; that
  is how a branch moved under a lane.
- **The main checkout is for merging, not for a second lane.** Run `make test`
  there after a merge to confirm the merged result; both are warm, so it is a
  relink (~45 s).
- **Stage explicit paths, never `git add -A`.** A slot can still hold a previous
  lane's leftovers; a stray scratch test file in a tracked tree breaks
  `make test` for whoever builds next.
- **A lane that changed the toolchain configuration invalidates every slot.**
  Cargo keys artifacts on `rustflags`, so after a `.cargo/config.toml` change
  each slot rebuilds once - run `tools/lane.sh setup` again to pay it up front
  rather than inside a lane's first turn.
- Disk: a warm slot is ~110 GB, of which `target/debug/build` is ~96 GB. Setting
  `CARGO_INCREMENTAL=0` in a slot saves ~14 GB and costs little when the edit is
  a one-file change followed by a full relink anyway.

## When a test earns its place

- One test per behaviour, at the layer that can observe it. A case that only
  restates a rewrite's mechanics after an end-to-end case covers the same input is
  noise.
- Prefer a table entry over a new function for a new expected value.
- A failure must say which statement and which expectation broke; the shared
  `check`/`replay` helpers in `tests/common` do that already.
- Timing-sensitive tests are the exception: there is exactly one, and its comment
  says so.
