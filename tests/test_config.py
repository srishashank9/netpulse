import json
import os
import subprocess

import pytest
import requests

from conftest import BINARY_PATH, REPO_ROOT, cleanup_stores, free_port, wait_until


def _base_env(tmp_path) -> dict:
    cfg = tmp_path / "targets.json"
    cfg.write_text(
        json.dumps(
            {
                "targets": [
                    {
                        "name": "Test-Cfg",
                        "host": "127.0.0.1",
                        "port": 6379,
                        "latency_threshold_ms": 100,
                        "hard_timeout_ms": 500,
                    }
                ]
            }
        )
    )
    env = os.environ.copy()
    env["TARGETS_FILE"] = str(cfg)
    env["PG_PASSWORD"] = env.get("PG_PASSWORD", "dummy_pass")
    return env


def test_missing_pg_password_fails_fast(tmp_path):
    env = _base_env(tmp_path)
    env.pop("PG_PASSWORD", None)
    res = subprocess.run([str(BINARY_PATH)], cwd=str(REPO_ROOT), env=env, capture_output=True, text=True, timeout=5)
    assert res.returncode == 1
    assert "PG_PASSWORD" in res.stderr


def test_missing_targets_file_fails_fast(tmp_path):
    env = _base_env(tmp_path)
    env["TARGETS_FILE"] = str(tmp_path / "does_not_exist.json")
    res = subprocess.run([str(BINARY_PATH)], cwd=str(REPO_ROOT), env=env, capture_output=True, text=True, timeout=5)
    assert res.returncode == 1
    assert "Cannot open targets config file" in res.stderr


@pytest.mark.parametrize(
    "payload",
    [
        "{not valid json",
        json.dumps({"targets": []}),
        json.dumps({"targets": [{"name": "Bad", "host": "127.0.0.1", "port": 70000, "latency_threshold_ms": 50}]}),
        json.dumps({"targets": [{"name": "Bad", "host": "127.0.0.1", "port": 80, "latency_threshold_ms": 0}]}),
    ],
)
def test_invalid_targets_json_fails_fast(tmp_path, payload):
    cfg = tmp_path / "bad.json"
    cfg.write_text(payload)
    env = _base_env(tmp_path)
    env["TARGETS_FILE"] = str(cfg)
    res = subprocess.run([str(BINARY_PATH)], cwd=str(REPO_ROOT), env=env, capture_output=True, text=True, timeout=5)
    assert res.returncode == 1
    assert "[Config Error]" in res.stderr


@pytest.mark.parametrize(
    "key,value",
    [
        ("API_PORT", "8080abc"),
        ("API_PORT", "99999"),
        ("WINDOW_SIZE", "0"),
        ("PROBE_INTERVAL_MS", "100"),
    ],
)
def test_invalid_numeric_env_fails_fast(tmp_path, key, value):
    env = _base_env(tmp_path)
    env[key] = value
    res = subprocess.run([str(BINARY_PATH)], cwd=str(REPO_ROOT), env=env, capture_output=True, text=True, timeout=5)
    assert res.returncode == 1
    assert key in res.stderr


def test_sigterm_exits_cleanly(tmp_path, db_settings, redis_client, pg_conn):
    target_name = "Test-Shutdown"
    cfg = tmp_path / "shutdown.json"
    cfg.write_text(
        json.dumps(
            {
                "targets": [
                    {
                        "name": target_name,
                        "host": "127.0.0.1",
                        "port": db_settings["redis_port"],
                        "latency_threshold_ms": 200,
                        "hard_timeout_ms": 500,
                    }
                ]
            }
        )
    )
    api_port = free_port()
    env = os.environ.copy()
    env.update(
        {
            "TARGETS_FILE": str(cfg),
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
    try:
        wait_until(
            lambda: requests.get(f"http://127.0.0.1:{api_port}/health", timeout=1).status_code == 200,
            timeout=10,
            desc="shutdown test server ready",
        )
        proc.terminate()
        exit_code = proc.wait(timeout=5)
        assert exit_code == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        cleanup_stores([target_name], redis_client, pg_conn)
