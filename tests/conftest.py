import json
import os
from pathlib import Path
import socket
import subprocess
import threading
import time

import psycopg2
import pytest
import redis
import requests

REPO_ROOT = Path(__file__).resolve().parent.parent
BINARY_PATH = REPO_ROOT / "build" / "netpulse"
TEST_TARGETS = ["Test-Healthy", "Test-Down"]


def _load_dotenv(path: Path) -> None:
    if not path.exists():
        return
    for raw_line in path.read_text().splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        os.environ.setdefault(key.strip(), val.strip().strip('"').strip("'"))


_load_dotenv(REPO_ROOT / ".env")


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_until(predicate, timeout: float = 20.0, interval: float = 0.2, desc: str = "condition"):
    deadline = time.monotonic() + timeout
    last_err = None
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except Exception as exc:  # noqa: BLE001
            last_err = exc
        time.sleep(interval)
    raise AssertionError(f"Timed out waiting for {desc} (last error: {last_err})")


class LocalHealthyTcpServer:
    """Minimal loopback TCP server that briefly holds connections open for TCP_INFO."""

    def __init__(self) -> None:
        self._stop = threading.Event()
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(16)
        self._sock.settimeout(0.2)
        self.port = self._sock.getsockname()[1]
        self._thread = threading.Thread(target=self._serve, daemon=True)

    def _serve(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                conn.settimeout(0.15)
                conn.recv(1)
            except OSError:
                pass
            finally:
                conn.close()

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._sock.close()
        self._thread.join(timeout=2)


def cleanup_stores(target_names: list[str], redis_client: redis.Redis, pg_conn) -> None:
    keys = []
    for name in target_names:
        keys.extend([f"netpulse:window:{name}", f"netpulse:status:{name}"])
    if keys:
        redis_client.delete(*keys)
    with pg_conn.cursor() as cur:
        cur.execute("DELETE FROM probe_history WHERE target_name = ANY(%s);", (target_names,))
        cur.execute("DELETE FROM state_transitions WHERE target_name = ANY(%s);", (target_names,))


@pytest.fixture(scope="session")
def db_settings() -> dict:
    return {
        "redis_host": os.environ.get("REDIS_HOST", "127.0.0.1"),
        "redis_port": int(os.environ.get("REDIS_PORT", "6379")),
        "pg_host": os.environ.get("PG_HOST", "127.0.0.1"),
        "pg_port": int(os.environ.get("PG_PORT", "5432")),
        "pg_db": os.environ.get("PG_DB", "netpulse"),
        "pg_user": os.environ.get("PG_USER", "netpulse"),
        "pg_password": os.environ["PG_PASSWORD"],
    }


@pytest.fixture(scope="session")
def redis_client(db_settings: dict):
    client = redis.Redis(
        host=db_settings["redis_host"],
        port=db_settings["redis_port"],
        decode_responses=True,
    )
    client.ping()
    return client


@pytest.fixture(scope="session")
def pg_conn(db_settings: dict):
    conn = psycopg2.connect(
        host=db_settings["pg_host"],
        port=db_settings["pg_port"],
        dbname=db_settings["pg_db"],
        user=db_settings["pg_user"],
        password=db_settings["pg_password"],
    )
    conn.autocommit = True
    try:
        yield conn
    finally:
        conn.close()


@pytest.fixture(scope="session")
def netpulse_env(tmp_path_factory, db_settings: dict, redis_client: redis.Redis, pg_conn):
    assert BINARY_PATH.exists(), f"Missing binary: {BINARY_PATH} (build with cmake first)"

    healthy_server = LocalHealthyTcpServer()
    healthy_server.start()
    closed_port = free_port()
    api_port = free_port()

    targets_path = tmp_path_factory.mktemp("cfg") / "targets.test.json"
    targets_path.write_text(
        json.dumps(
            {
                "targets": [
                    {
                        "name": "Test-Healthy",
                        "host": "127.0.0.1",
                        "port": healthy_server.port,
                        "latency_threshold_ms": 500,
                        "hard_timeout_ms": 500,
                    },
                    {
                        "name": "Test-Down",
                        "host": "127.0.0.1",
                        "port": closed_port,
                        "latency_threshold_ms": 500,
                        "hard_timeout_ms": 500,
                    },
                ]
            }
        )
    )

    cleanup_stores(TEST_TARGETS, redis_client, pg_conn)

    env = os.environ.copy()
    env.update(
        {
            "TARGETS_FILE": str(targets_path),
            "REDIS_HOST": db_settings["redis_host"],
            "REDIS_PORT": str(db_settings["redis_port"]),
            "PG_HOST": db_settings["pg_host"],
            "PG_PORT": str(db_settings["pg_port"]),
            "PG_DB": db_settings["pg_db"],
            "PG_USER": db_settings["pg_user"],
            "PG_PASSWORD": db_settings["pg_password"],
            "API_HOST": "127.0.0.1",
            "API_PORT": str(api_port),
            "PROBE_INTERVAL_MS": "500",
            "WINDOW_SIZE": "3",
        }
    )

    proc = subprocess.Popen(
        [str(BINARY_PATH)],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    base_url = f"http://127.0.0.1:{api_port}"

    try:
        wait_until(
            lambda: requests.get(f"{base_url}/health", timeout=1).status_code == 200,
            timeout=10,
            desc="HTTP /health ready",
        )

        def ready_for_assertions() -> bool:
            if proc.poll() is not None:
                out, err = proc.communicate()
                raise RuntimeError(f"NetPulse exited early ({proc.returncode}): {out}\n{err}")

            st = requests.get(f"{base_url}/api/status", timeout=2).json()
            by_name = {t["name"]: t for t in st.get("targets", [])}
            if by_name.get("Test-Healthy", {}).get("state") != "HEALTHY":
                return False
            if (
                by_name.get("Test-Down", {}).get("state") != "DOWN"
                or by_name.get("Test-Down", {}).get("failures") != 3
            ):
                return False

            hist = requests.get(f"{base_url}/api/history?limit=200", timeout=2).json()
            healthy_probes = [p for p in hist["probes"] if p["target_name"] == "Test-Healthy"]
            down_probes = [p for p in hist["probes"] if p["target_name"] == "Test-Down"]
            down_transitions = [
                tr
                for tr in hist["transitions"]
                if tr["target_name"] == "Test-Down" and tr["to_state"] == "DOWN"
            ]
            return len(healthy_probes) >= 3 and len(down_probes) >= 3 and len(down_transitions) >= 1

        wait_until(ready_for_assertions, timeout=20, desc="3+ cycles & DOWN transition persisted")

        yield {
            "base_url": base_url,
            "proc": proc,
            "healthy_port": healthy_server.port,
            "closed_port": closed_port,
        }
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        healthy_server.stop()
        cleanup_stores(TEST_TARGETS, redis_client, pg_conn)
