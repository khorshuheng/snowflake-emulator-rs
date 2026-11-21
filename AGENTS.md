# Working in this repository

## Tests: Rust or Python

**Run the suites through `make`, not the bare tools**: `make test` (Rust, via
cargo-nextest: 686 tests in ~3.4 s) and `make test-python` (connector, via
pytest-xdist). Plain `cargo test` runs the twelve test binaries one after another
and pays each one's slowest test in turn, ~2 s more for the same result; plain
`pytest` picks `-n auto`, which oversubscribes above a handful of cores. Cargo
cannot be pointed at nextest for `cargo test` itself — a `[alias] test` is
shadowed by the built-in and only earns a warning on every invocation — so the
make targets are the default, and `make setup-nextest` covers a fresh machine.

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

Measured: the whole Rust suite is 686 tests, ~3.4 s under `cargo-nextest` (`make test`)
and 5.3 s under plain `cargo test --all-targets`, one test excluded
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

## When a test earns its place

- One test per behaviour, at the layer that can observe it. A case that only
  restates a rewrite's mechanics after an end-to-end case covers the same input is
  noise.
- Prefer a table entry over a new function for a new expected value.
- A failure must say which statement and which expectation broke; the shared
  `check`/`replay` helpers in `tests/common` do that already.
- Timing-sensitive tests are the exception: there is exactly one, and its comment
  says so.
