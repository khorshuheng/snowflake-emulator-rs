import os
import pathlib
import socket
import subprocess
import time
import urllib.request

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[2]
BINARY = ROOT / "target" / "debug" / "snowflake-emulator"

# Storage directory of the session-scoped emulator, exposed to tests that assert
# on on-disk state (for example the purge of session temporary tables).
STATE: dict[str, pathlib.Path] = {}


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _wait_for_health(port: int, timeout: float = 30.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as response:
                if response.status == 200:
                    return
        except Exception:
            time.sleep(0.1)
    raise RuntimeError(f"emulator did not become healthy on port {port}")


@pytest.fixture(scope="session")
def emulator_port(tmp_path_factory):
    if not BINARY.exists():
        subprocess.run(["cargo", "build"], cwd=ROOT, check=True)
    storage = tmp_path_factory.mktemp("sfemu-data")
    STATE["storage"] = storage
    port = _free_port()
    process = subprocess.Popen(
        [
            str(BINARY),
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--storage-path",
            str(storage),
        ],
        cwd=ROOT,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env={**os.environ, "RUST_LOG": "warn"},
    )
    try:
        _wait_for_health(port)
        yield port
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()


@pytest.fixture(scope="session")
def emulator_storage(emulator_port):
    """Storage directory of the running emulator."""
    del emulator_port
    return STATE["storage"]


@pytest.fixture()
def connector_factory(emulator_port):
    """Opens extra connections so tests can compare separate client sessions."""
    import snowflake.connector

    connections = []

    def connect(**overrides):
        con = snowflake.connector.connect(
            **{
                "user": "test_user",
                "password": "test_password",
                "account": "test_account",
                "host": "127.0.0.1",
                "port": emulator_port,
                "protocol": "http",
                "disable_ocsp_checks": True,
                "login_timeout": 10,
                "network_timeout": 10,
                **overrides,
            }
        )
        connections.append(con)
        return con

    try:
        yield connect
    finally:
        for con in connections:
            try:
                con.close()
            except Exception:
                pass


# Session parameters the suite may change; every test starts from these.
DEFAULT_SESSION_STATEMENTS = (
    "ALTER SESSION SET TIMEZONE = 'America/Los_Angeles'",
    "ALTER SESSION SET TIMESTAMP_TYPE_MAPPING = TIMESTAMP_NTZ",
    "ALTER SESSION SET WEEK_START = 0",
    "ALTER SESSION SET WEEK_OF_YEAR_POLICY = 0",
    "ALTER SESSION SET TWO_DIGIT_CENTURY_START = 1970",
    "USE DATABASE emulator_db",
    "USE SCHEMA emulator_db.public",
)


def _connect(emulator_port):
    import snowflake.connector

    return snowflake.connector.connect(
        user="test_user",
        password="test_password",
        account="test_account",
        host="127.0.0.1",
        port=emulator_port,
        protocol="http",
        disable_ocsp_checks=True,
        login_timeout=10,
        network_timeout=10,
    )


@pytest.fixture(scope="session")
def shared_connection(emulator_port):
    """One connection for the whole run.

    Logging in costs ~40 ms here, and 37 ms of that is the connector's own Rust
    core building a tokio runtime (a worker thread per core) inside
    `connection_init`; the emulator answers the login itself in ~2 ms. A fresh
    session per test would pay that ~236 times. Tests that need a *separate*
    session (multi-session and temporary-table behaviour) ask
    `connector_factory` for one, which is the only thing that requires it.
    """
    con = _connect(emulator_port)
    try:
        yield con
    finally:
        con.close()


@pytest.fixture()
def connection(shared_connection):
    """The shared session, reset to the documented defaults for this test."""
    cursor = shared_connection.cursor()
    for statement in DEFAULT_SESSION_STATEMENTS:
        cursor.execute(statement)
    return shared_connection
