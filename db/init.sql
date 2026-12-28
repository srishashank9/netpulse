CREATE TABLE IF NOT EXISTS probe_history (
    id                 BIGSERIAL PRIMARY KEY,
    cycle              INT NOT NULL,
    target_name        VARCHAR(64) NOT NULL,
    probe_status       VARCHAR(16) NOT NULL,
    alert_state        VARCHAR(16) NOT NULL,
    connect_latency_ms DOUBLE PRECISION NOT NULL,
    kernel_rtt_ms      DOUBLE PRECISION NOT NULL,
    retransmits        INT NOT NULL,
    error_detail       TEXT,
    recorded_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_probe_history_target_time
    ON probe_history (target_name, recorded_at DESC);

CREATE TABLE IF NOT EXISTS state_transitions (
    id                   BIGSERIAL PRIMARY KEY,
    cycle                INT NOT NULL,
    target_name          VARCHAR(64) NOT NULL,
    from_state           VARCHAR(16) NOT NULL,
    to_state             VARCHAR(16) NOT NULL,
    consecutive_failures INT NOT NULL,
    transitioned_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
