PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS domains (
    domain_id              TEXT PRIMARY KEY,
    manager_host           TEXT NOT NULL,
    active_client_id       TEXT,
    client_mode            TEXT NOT NULL DEFAULT 'persistent'
                           CHECK (client_mode IN ('persistent', 'on_demand')),
    lease_epoch            INTEGER NOT NULL DEFAULT 0,
    lease_expires_at       TEXT,
    polarity               TEXT NOT NULL CHECK (polarity IN ('fixed', 'event', 'hybrid_pressure')),
    interval_sec           INTEGER CHECK (interval_sec IS NULL OR interval_sec > 0),
    min_cooldown_sec       INTEGER NOT NULL DEFAULT 0 CHECK (min_cooldown_sec >= 0),
    preempt_absorbs_next   INTEGER NOT NULL DEFAULT 1 CHECK (preempt_absorbs_next IN (0, 1)),
    pressure_trigger       REAL,
    status                 TEXT NOT NULL DEFAULT 'active'
                           CHECK (status IN ('active', 'paused', 'blocked', 'discretion_pending')),
    next_due_at            TEXT,
    cooldown_until         TEXT,
    last_pressure_score    REAL NOT NULL DEFAULT 0.0,
    last_inventory_ready   INTEGER NOT NULL DEFAULT 0,
    last_ledger_hash       TEXT,
    registry_rev           INTEGER NOT NULL DEFAULT 1,
    updated_at             TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS mandates (
    mandate_id             TEXT PRIMARY KEY,
    domain_id              TEXT NOT NULL REFERENCES domains(domain_id) ON DELETE CASCADE,
    lease_epoch            INTEGER NOT NULL DEFAULT 0,
    directive              TEXT NOT NULL
                           CHECK (directive IN ('HOLD', 'EXECUTE_PREEMPT', 'EXECUTE_EVERGREEN', 'SKIP_NEXT', 'SPAWN_AGENT')),
    status                 TEXT NOT NULL DEFAULT 'issued'
                           CHECK (status IN ('issued', 'fulfilled', 'aborted', 'blocked', 'expired')),
    issued_at              TEXT NOT NULL,
    expires_at             TEXT NOT NULL,
    resolved_at            TEXT,
    artifact_ref           TEXT
);

CREATE INDEX IF NOT EXISTS idx_mandates_domain_status
    ON mandates(domain_id, status, issued_at DESC);

CREATE TABLE IF NOT EXISTS flags (
    flag_id                INTEGER PRIMARY KEY AUTOINCREMENT,
    domain_id              TEXT NOT NULL REFERENCES domains(domain_id) ON DELETE CASCADE,
    code                   TEXT NOT NULL,
    severity               TEXT NOT NULL CHECK (severity IN ('info', 'warn', 'block')),
    context_slice          TEXT NOT NULL,
    raised_at              TEXT NOT NULL,
    cleared_at             TEXT,
    resolution             TEXT
);

CREATE INDEX IF NOT EXISTS idx_flags_domain_open
    ON flags(domain_id, cleared_at, raised_at DESC);

CREATE TABLE IF NOT EXISTS telemetry_events (
    event_id               INTEGER PRIMARY KEY AUTOINCREMENT,
    domain_id              TEXT NOT NULL REFERENCES domains(domain_id) ON DELETE CASCADE,
    recorded_at            TEXT NOT NULL,
    pressure_score         REAL NOT NULL DEFAULT 0.0,
    inventory_ready        INTEGER NOT NULL DEFAULT 0,
    cooldown_until         TEXT,
    mandate_id             TEXT,
    mandate_status         TEXT,
    raw_metrics_yaml       TEXT
);

CREATE INDEX IF NOT EXISTS idx_telemetry_domain_time
    ON telemetry_events(domain_id, recorded_at DESC);