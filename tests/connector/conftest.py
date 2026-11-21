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


@pytest.fixture()
def connection(emulator_port):
    import snowflake.connector

    con = snowflake.connector.connect(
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
    try:
        yield con
    finally:
        con.close()
