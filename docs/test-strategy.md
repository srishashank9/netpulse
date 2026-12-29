# NetPulse Test Strategy

## 1. Objectives
Verify that NetPulse fails fast on bad configuration, suppresses transient alert flapping via its Redis sliding window, persists accurate audit logs to PostgreSQL, serves valid REST/dashboard contracts, and shuts down cleanly without losing queued writes.

## 2. Test Layers

| Layer | Scope | Tooling | Execution |
| :--- | :--- | :--- | :--- |
| **Config & CLI Negative Tests** | Missing `PG_PASSWORD`, missing/malformed `targets.json`, invalid ports/intervals, `SIGTERM` exit code `0` | `pytest` + `subprocess` | Automated in CI |
| **Functional API Tests** | `/`, `/health`, `/status`, `/api/status`, `/history`, `/api/history`, CORS headers, `?limit=` clamping, CSS regression | `pytest` + `requests` | Automated in CI |
| **Integration & Persistence Tests** | Exact Redis keys (`netpulse:window:*`, `netpulse:status:*`), `SUSPECT -> DOWN` transition at 3 consecutive failures, PostgreSQL `probe_history` & `state_transitions` rows | `pytest` + `redis-py` + `psycopg2` | Automated in CI |
| **Fault-Injection / Chaos Tests** | Simulated packet loss & latency spikes on outbound ports | Linux `tc netem` | Manual pre-release |

## 3. Determinism & Isolation
- CI never probes external internet endpoints; tests bind an ephemeral local TCP server (`Test-Healthy`) and an immediately closed local port (`Test-Down`).
- Each session chooses an unused ephemeral HTTP port so tests never collide with a locally running instance.
- Fixture teardown deletes only `Test-*` keys/rows so developer telemetry remains intact.

## 4. CI Quality Gate
Every Pull Request and push to `main` runs `.github/workflows/ci.yml` against fresh Redis 7 and PostgreSQL 16 service containers initialized from `db/init.sql`, compiles `netpulse` in Release mode, and requires `pytest -v` to pass.

## 5. Planned Additions
- **C++ Unit Tests (`CTest`):** Extract the pure sliding-window decision logic out of `StateManager` so edge cases (`0/1/2/3` failures, recovery hysteresis, Redis outage fallback) run without live Redis.
- **Container Smoke Test:** Run `pytest` against the Docker Compose stack in Step 3.
