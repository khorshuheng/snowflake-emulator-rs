PYTHON ?= python3

help:
	@echo "build            build the binary"
	@echo "check            cargo check all targets"
	@echo "test             run Rust tests"
	@echo "test-python      run the snowflake-connector-python compatibility suite"
	@echo "run              run the server"
	@echo "fmt              format the workspace"
	@echo "clippy           lint with warnings denied"

build:
	cargo build --locked

check:
	cargo check --all-targets --locked

test:
	cargo test --all-targets --locked

# `pytest-xdist` is optional: with it installed the suite runs one emulator per
# worker. Without it the same tests run serially.
test-python:
	@if $(PYTHON) -c "import xdist" >/dev/null 2>&1; then \
		$(PYTHON) -m pytest tests/connector -q -n auto; \
	else \
		$(PYTHON) -m pytest tests/connector -q; \
	fi

run:
	cargo run --locked -- --host 127.0.0.1 --port 8000

fmt:
	cargo fmt --all

clippy:
	cargo clippy --all-targets --locked -- -D warnings

clean:
	cargo clean
