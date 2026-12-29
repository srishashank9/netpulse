import pytest
import requests


def test_health_endpoint(netpulse_env):
    r = requests.get(f"{netpulse_env['base_url']}/health", timeout=2)
    assert r.status_code == 200
    assert r.json() == {"status": "ok", "service": "netpulse"}


def test_dashboard_html_and_css_fix(netpulse_env):
    r = requests.get(f"{netpulse_env['base_url']}/", timeout=2)
    assert r.status_code == 200
    assert "text/html" in r.headers.get("Content-Type", "")
    assert "NetPulse Telemetry" in r.text
    assert "* { box-sizing: border-box;" in r.text
    assert "- { box-sizing: border-box;" not in r.text


@pytest.mark.parametrize("path", ["/status", "/api/status"])
def test_status_contract_and_anti_flapping(netpulse_env, path):
    r = requests.get(f"{netpulse_env['base_url']}{path}", timeout=2)
    assert r.status_code == 200
    assert r.headers.get("Access-Control-Allow-Origin") == "*"

    body = r.json()
    assert "timestamp" in body
    assert body["summary"]["total"] == 2
    assert (
        body["summary"]["healthy"]
        + body["summary"]["degraded"]
        + body["summary"]["suspect"]
        + body["summary"]["down"]
        == 2
    )

    by_name = {t["name"]: t for t in body["targets"]}
    healthy = by_name["Test-Healthy"]
    down = by_name["Test-Down"]

    assert healthy["state"] == "HEALTHY"
    assert healthy["failures"] == 0
    assert len(healthy["window"]) == 3
    assert healthy["window"] == ["1", "1", "1"]
    assert healthy["connect_ms"] >= 0
    assert healthy["kernel_rtt_ms"] >= 0

    assert down["state"] == "DOWN"
    assert down["failures"] == 3
    assert down["window"] == ["0", "0", "0"]


@pytest.mark.parametrize("path", ["/history", "/api/history"])
def test_history_contract(netpulse_env, path):
    r = requests.get(f"{netpulse_env['base_url']}{path}", timeout=2)
    assert r.status_code == 200
    assert r.headers.get("Access-Control-Allow-Origin") == "*"

    body = r.json()
    assert "probes" in body and "transitions" in body and "aggregates" in body

    aggs = {a["target_name"]: a for a in body["aggregates"]}
    assert aggs["Test-Healthy"]["total_probes"] >= 3
    assert aggs["Test-Healthy"]["availability_pct"] == 100.0
    assert aggs["Test-Down"]["total_probes"] >= 3
    assert aggs["Test-Down"]["availability_pct"] == 0.0

    down_transitions = [
        tr for tr in body["transitions"] if tr["target_name"] == "Test-Down" and tr["to_state"] == "DOWN"
    ]
    assert len(down_transitions) >= 1
    assert down_transitions[0]["from_state"] == "SUSPECT"
    assert down_transitions[0]["consecutive_failures"] == 3


@pytest.mark.parametrize(
    "query,min_len,max_len",
    [
        ("limit=1", 1, 1),
        ("limit=0", 1, 1),
        ("limit=-5", 1, 1),
        ("limit=9999", 6, 200),
        ("limit=notanumber", 6, 40),
    ],
)
def test_history_limit_clamping(netpulse_env, query, min_len, max_len):
    r = requests.get(f"{netpulse_env['base_url']}/api/history?{query}", timeout=2)
    assert r.status_code == 200
    count = len(r.json()["probes"])
    assert min_len <= count <= max_len


def test_redis_direct_schema(netpulse_env, redis_client):
    window = redis_client.lrange("netpulse:window:Test-Down", 0, -1)
    assert window == ["0", "0", "0"]

    h = redis_client.hgetall("netpulse:status:Test-Healthy")
    assert {"state", "connect_ms", "kernel_rtt_ms", "retrans", "failures"} <= set(h.keys())
    assert h["state"] == "HEALTHY"
    assert h["failures"] == "0"


def test_postgres_direct_persistence(netpulse_env, pg_conn):
    with pg_conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*) FROM probe_history WHERE target_name = %s AND probe_status = 'HEALTHY';",
            ("Test-Healthy",),
        )
        assert cur.fetchone()[0] >= 3

        cur.execute(
            "SELECT from_state, to_state, consecutive_failures "
            "FROM state_transitions WHERE target_name = %s AND to_state = 'DOWN' "
            "ORDER BY id DESC LIMIT 1;",
            ("Test-Down",),
        )
        row = cur.fetchone()
        assert row == ("SUSPECT", "DOWN", 3)
