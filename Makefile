PYTHON ?=
UV ?= uv
# One environment per checkout, created by `make setup-python`. uv hardlinks its
# cache, so a fresh `.venv` costs ~2 MB of disk (a copied one is what breaks: the
# console scripts keep the old path and the hardlinks become real copies).
# Workers for the connector suite. Each worker starts its own emulator and pays
# the connector's login, so `auto` (one per core) oversubscribes above a handful
# of cores. Default to half the cores, clamped to 4..16; pin it
# with `make test-python PYTEST_WORKERS=8`.
PYTEST_WORKERS ?= $(shell nproc | awk '{n = int($$1 / 2); if (n < 4) n = 4; if (n > 16) n = 16; print n}')
# A spawned thread's stack defaults to 2 MiB — `cargo test` and `cargo-nextest`
# agree on that, so the two runners see the same frames — and an unoptimized
# statement chain needs more. Nothing here sets it: `.cargo/config.toml` raises the
# stack to 4 MiB through cargo's `[env]`, which every cargo-run process inherits,
# `make test` and a bare `cargo test` alike. The value is not `force`d, so
# `RUST_MIN_STACK=1048576 make test` still lowers it to check whether a new
# failure is about stack (the suite overflows there and is green at 2 MiB).
# `cargo test` runs one test binary after another, and a binary's wall time is its
# own slowest test, so a suite split into many targets pays one maximum each. The
# suite is one binary now (`tests/it/main.rs`), so the two runners are within
# noise of each other: `cargo test --all-targets` 3.5 s against nextest's 4.0 s,
# where one binary per topic file made `cargo test` 42 s. `make test` uses nextest
# for its process-per-test isolation; `cargo test --all-targets` remains the
# plain-runner reference and has no doctests to lose (there are none).
# The crates.io replacement used by `build-offline`: every dependency for the
# pinned `Cargo.lock` is in the `vendor` submodule, so the build reads no
# registry. Passed with `--config` rather than installed as the default, which
# keeps an ordinary `make build` on crates.io and makes a stale vendor tree a
# `build-offline` failure instead of a whole-checkout one.
OFFLINE_CFG ?= .cargo/config.vendored.toml
NEXTEST ?= cargo nextest
# `uv run --frozen` uses the locked environment from pyproject.toml/uv.lock;
# `make test-python PYTHON=/path/to/python` runs against another interpreter.
# The module form avoids a stale console-script shebang in a copied venv.
PYTEST = $(if $(PYTHON),$(PYTHON) -m pytest,$(UV) run --frozen python -m pytest)
# The prose checker. Plain python3: it reads tracked files through `git ls-files`
# and needs nothing else, so `make check` does not depend on the test venv.
DOCS_LINT ?= python3 tools/docs_lint.py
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
# Scoped to the crate: cargo-machete walks the `vendor/` submodule as well, and an
# upstream crate's optional dependency is not ours to remove, so the unscoped run
# fails on a clean tree. This is the check that catches a declared dependency
# nothing references; the workspace's `unused_crate_dependencies` does not report
# it (see the note in `Cargo.toml`).
MACHETE ?= cargo machete crates/snowflake-emulator
# Secret scanning is `gitleaks`, not a cargo tool: it reads git objects, not the
# crate graph. `.gitleaks.toml` extends the maintained ruleset with a
# low-entropy password rule (see that file). `make secrets` scans every commit;
# `.git/hooks/pre-commit` runs the same config on staged changes.
GITLEAKS ?= gitleaks

help:
	@echo "build            build the binary"
	@echo "build-offline    build the binary from vendor/, no network (git submodule update --init vendor)"
	@echo "release-offline  build the release binary from vendor/, no network"
	@echo "vendor-init      check out the vendor/ submodule if it is empty"
	@echo "check            cargo check all targets, then docs-lint"
	@echo "docs-lint        fail on prose that will go out of date"
	@echo "test             run Rust tests (cargo-nextest; 4 MiB thread stack from .cargo/config.toml)"
	@echo "setup-nextest    install cargo-nextest (pacman -S cargo-nextest is quicker)"
	@echo "setup-python     create the connector test environment with uv"
	@echo "test-python      run the connector suite (pytest-xdist, PYTEST_WORKERS=half the cores)"
	@echo "run              run the server"
	@echo "fmt              format the workspace"
	@echo "clippy           lint with warnings denied"
	@echo "deny             dependency review: advisories, licences, bans (cargo deny check)"
	@echo "machete          declared-but-unused dependencies (cargo machete)"
	@echo "secrets          scan every commit for credentials (gitleaks, .gitleaks.toml)"
	$(LOCAL_HELP)

build:
	cargo build --locked

# `--offline` is the assertion, not an optimization: with the source replaced it
# confirms nothing reaches for the index, and a missing crate fails here rather
# than being fetched quietly.
build-offline: vendor-init
	cargo --config $(OFFLINE_CFG) build --locked --offline

release-offline: vendor-init
	cargo --config $(OFFLINE_CFG) build --release --locked --offline

# `git submodule update` is a no-op when vendor/ already sits at the commit this
# checkout records, and it is what moves it there after a reset — the lane pool
# resets a slot to `main`, so a slot can hold a previous snapshot, which
# `--locked` refuses. It is allowed to fail: a tree where vendor/ was copied in
# rather than checked out has no submodule to update, and the check that follows
# decides either way.
vendor-init:
	@git submodule update --init vendor >/dev/null 2>&1 || true
	@ls vendor/*/.cargo-checksum.json >/dev/null 2>&1 || { \
		echo "vendor/ is empty: git submodule update --init vendor failed"; exit 1; \
	}

check: docs-lint
	cargo check --all-targets --locked

# Prose earns its place by being true now: a comment states an invariant, a doc
# states what the emulator answers, and the measurement or the "we changed X
# because Y" goes in the commit message, where nothing later claims it is
# current. `tools/docs_lint.py` fails on a source-line reference, a build or test
# measurement, a test count, a stale dependency path, a comment narrating the
# previous implementation, and a backticked symbol the crate no longer has.
docs-lint:
	$(DOCS_LINT)

test:
	$(NEXTEST) run --locked

test-offline: vendor-init
	$(NEXTEST) run --locked --offline --config $(OFFLINE_CFG)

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

secrets:
	@command -v $(GITLEAKS) >/dev/null || { \
		echo "gitleaks is not installed: pacman -S gitleaks, or" \
		     "gh release download v8.30.1 -R gitleaks/gitleaks -p 'gitleaks_*_linux_x64.tar.gz'"; exit 1; }
	$(GITLEAKS) git --log-opts=--all .

clean:
	cargo clean
