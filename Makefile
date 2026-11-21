PYTHON ?=
UV ?= uv
# One environment per checkout, created by `make setup-python`. uv hardlinks its
# cache, so a fresh `.venv` costs ~2 MB of disk (a copied one is what breaks: the
# console scripts keep the old path and the hardlinks become real copies).
# Workers for the connector suite: `auto` uses one per core. Each worker starts its
# own emulator, so very high core counts plateau; `make test-python
# PYTEST_WORKERS=8` pins it.
PYTEST_WORKERS ?= auto
# `uv run --frozen` uses the locked environment from pyproject.toml/uv.lock;
# `make test-python PYTHON=/path/to/python` runs against another interpreter.
# The module form avoids a stale console-script shebang in a copied venv.
PYTEST = $(if $(PYTHON),$(PYTHON) -m pytest,$(UV) run --frozen python -m pytest)

help:
	@echo "build            build the binary"
	@echo "check            cargo check all targets"
	@echo "test             run Rust tests"
	@echo "setup-python     create the connector test environment with uv"
	@echo "test-python      run the connector suite (pytest-xdist, PYTEST_WORKERS=auto)"
	@echo "run              run the server"
	@echo "fmt              format the workspace"
	@echo "clippy           lint with warnings denied"

build:
	cargo build --locked

check:
	cargo check --all-targets --locked

test:
	cargo test --all-targets --locked

setup-python:
	$(UV) sync

test-python:
	$(PYTEST) tests/connector -q -n $(PYTEST_WORKERS)

run:
	cargo run --locked -- --host 127.0.0.1 --port 8000

fmt:
	cargo fmt --all

clippy:
	cargo clippy --all-targets --locked -- -D warnings

clean:
	cargo clean
