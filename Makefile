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

test-python:
	$(PYTHON) -m pytest tests/connector -q

run:
	cargo run --locked -- --host 127.0.0.1 --port 8000

fmt:
	cargo fmt --all

clippy:
	cargo clippy --all-targets --locked -- -D warnings

clean:
	cargo clean
