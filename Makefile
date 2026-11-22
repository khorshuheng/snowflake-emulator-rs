PYTHON ?=
UV ?= uv
# One environment per checkout, created by `make setup-python`. uv hardlinks its
# cache, so a fresh `.venv` costs ~2 MB of disk (a copied one is what breaks: the
# console scripts keep the old path and the hardlinks become real copies).
# Workers for the connector suite. Each worker starts its own emulator and pays
# the connector's ~300 ms login, so `auto` (one per core) oversubscribes above a
# handful of cores: measured 251 tests on 32 cores, `-n auto` 3.9-4.7 s against
# 3.0-3.2 s at 8-16 workers. Default to half the cores, clamped to 4..16; pin it
# with `make test-python PYTEST_WORKERS=8`.
PYTEST_WORKERS ?= $(shell nproc | awk '{n = int($$1 / 2); if (n < 4) n = 4; if (n > 16) n = 16; print n}')
# `cargo test` spawns one thread per test, and a spawned thread's stack defaults to
# 2 MiB — the stack the suite is measured against (`cargo-nextest` uses the same
# default, so the two runners agree). Nothing here raises it: `Cargo.toml`'s dev
# profile compiles this crate at `opt-level = 1`, which is what stopped a `MERGE`
# or an `ALTER TABLE` chain from touching the 2 MiB limit in a debug build.
# `RUST_MIN_STACK` remains a way to diagnose a regression (the suite is green at
# half the default, so `RUST_MIN_STACK=1048576 make test` says whether a new
# failure is about stack), not something `make test` needs.
# `cargo test` runs one test binary after another, and a binary's wall time is its
# own slowest test, so sixteen targets pay sixteen maxima. cargo-nextest schedules
# individual tests across the binaries instead: ~4 s against ~8 s here. `make test`
# uses it; `cargo test --all-targets` remains the plain-runner reference and has no
# doctests to lose (there are none).
NEXTEST ?= cargo nextest
# `uv run --frozen` uses the locked environment from pyproject.toml/uv.lock;
# `make test-python PYTHON=/path/to/python` runs against another interpreter.
# The module form avoids a stale console-script shebang in a copied venv.
PYTEST = $(if $(PYTHON),$(PYTHON) -m pytest,$(UV) run --frozen python -m pytest)
# Machine-local targets live in a gitignored `Makefile.local`: anything that
# needs a service, a path, or a binary this checkout cannot assume. `-include`
# keeps a checkout without that file working, and `LOCAL_HELP` lets the local
# file add its own `make help` lines.
-include Makefile.local

# Dependency review, as opposed to code review: both read Cargo.toml/Cargo.lock
# and answer "what are we shipping", which changes with `cargo update` rather than
# with an edit. `deny` fetches the RustSec database on its first run, so it is not
# part of `test`; `deny.toml` records what this workspace accepts and why.
DENY ?= cargo deny
MACHETE ?= cargo machete

help:
	@echo "build            build the binary"
	@echo "check            cargo check all targets"
	@echo "test             run Rust tests (cargo-nextest; green on the default 2 MiB test stack)"
	@echo "setup-nextest    install cargo-nextest (pacman -S cargo-nextest is quicker)"
	@echo "setup-python     create the connector test environment with uv"
	@echo "test-python      run the connector suite (pytest-xdist, PYTEST_WORKERS=half the cores)"
	@echo "run              run the server"
	@echo "fmt              format the workspace"
	@echo "clippy           lint with warnings denied"
	@echo "deny             dependency review: advisories, licences, bans (cargo deny check)"
	@echo "machete          declared-but-unused dependencies (cargo machete)"
	$(LOCAL_HELP)

build:
	cargo build --locked

check:
	cargo check --all-targets --locked

test:
	$(NEXTEST) run --locked

setup-python:
	$(UV) sync

setup-nextest:
	cargo install cargo-nextest --locked

test-python:
	$(PYTEST) tests/connector -q -n $(PYTEST_WORKERS)

run:
	cargo run --locked -- --host 127.0.0.1 --port 8000

fmt:
	cargo fmt --all

clippy:
	cargo clippy --all-targets --locked -- -D warnings

deny:
	@command -v cargo-deny >/dev/null || { \
		echo "cargo-deny is not installed: cargo install cargo-deny --locked"; exit 1; }
	$(DENY) check

machete:
	@command -v cargo-machete >/dev/null || { \
		echo "cargo-machete is not installed: cargo install cargo-machete --locked"; exit 1; }
	$(MACHETE)

clean:
	cargo clean
