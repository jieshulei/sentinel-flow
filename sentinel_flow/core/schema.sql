PRAGMA application_id = 0x53464C57;
PRAGMA user_version = 2;

CREATE TABLE input_events (
    seq INTEGER PRIMARY KEY,
    job TEXT NOT NULL,
    slot TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('report', 'repair')),
    indexed INTEGER NOT NULL CHECK (indexed >= 0),
    fingerprint TEXT NOT NULL,
    source_seq INTEGER REFERENCES input_events(seq),
    CHECK ((kind = 'repair') = (source_seq IS NOT NULL)),
    UNIQUE (job, slot, kind, fingerprint)
);
CREATE UNIQUE INDEX one_repair_per_slot ON input_events (job, slot) WHERE kind = 'repair';

CREATE TABLE first_decisions (
    job TEXT NOT NULL,
    slot TEXT NOT NULL,
    cutoff TEXT NOT NULL,
    decided_at TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('healthy', 'unknown')),
    reason TEXT NOT NULL,
    report_seq INTEGER REFERENCES input_events(seq),
    baseline_seq INTEGER REFERENCES input_events(seq),
    indexed INTEGER,
    delta INTEGER,
    PRIMARY KEY (job, slot)
);

CREATE TRIGGER immutable_input_update BEFORE UPDATE ON input_events
BEGIN SELECT RAISE(ABORT, 'input events are append-only'); END;
CREATE TRIGGER immutable_input_delete BEFORE DELETE ON input_events
BEGIN SELECT RAISE(ABORT, 'input events are append-only'); END;
CREATE TRIGGER immutable_input_replace BEFORE INSERT ON input_events WHEN EXISTS (
    SELECT 1 FROM input_events AS saved
    WHERE saved.seq = NEW.seq OR (
        saved.job = NEW.job AND saved.slot = NEW.slot AND saved.kind = NEW.kind
        AND (saved.fingerprint = NEW.fingerprint OR NEW.kind = 'repair')
    )
)
BEGIN SELECT RAISE(ABORT, 'input events are append-only'); END;
CREATE TRIGGER immutable_first_update BEFORE UPDATE ON first_decisions
BEGIN SELECT RAISE(ABORT, 'first decisions are append-only'); END;
CREATE TRIGGER immutable_first_delete BEFORE DELETE ON first_decisions
BEGIN SELECT RAISE(ABORT, 'first decisions are append-only'); END;
CREATE TRIGGER immutable_first_replace BEFORE INSERT ON first_decisions WHEN EXISTS (
    SELECT 1 FROM first_decisions AS saved WHERE saved.job = NEW.job AND saved.slot = NEW.slot
)
BEGIN SELECT RAISE(ABORT, 'first decisions are append-only'); END;

CREATE TABLE worker_lease (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    owner TEXT NOT NULL,
    generation INTEGER NOT NULL,
    heartbeat_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);
CREATE TABLE worker_takeovers (
    generation INTEGER PRIMARY KEY,
    owner TEXT NOT NULL,
    acquired_at TEXT NOT NULL
);

CREATE TABLE outbox (
    key TEXT PRIMARY KEY,
    job TEXT NOT NULL,
    slot TEXT NOT NULL,
    reason TEXT NOT NULL,
    channel TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN (
        'pending', 'leased', 'retry_wait', 'delivered',
        'expired', 'dead_letter', 'delivery_unknown', 'superseded'
    )),
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    next_attempt_at TEXT,
    lease_token TEXT,
    lease_until TEXT,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    supports_idempotency INTEGER CHECK (supports_idempotency IN (0, 1)),
    superseded_by_repair INTEGER REFERENCES input_events(seq),
    superseded_at TEXT,
    FOREIGN KEY (job, slot) REFERENCES first_decisions(job, slot),
    CHECK ((lease_token IS NULL) = (lease_until IS NULL)),
    CHECK (
        (status = 'superseded' AND superseded_by_repair IS NOT NULL
            AND superseded_at IS NOT NULL AND attempt_count = 0
            AND lease_token IS NULL AND next_attempt_at IS NULL)
        OR (status <> 'superseded' AND superseded_by_repair IS NULL AND superseded_at IS NULL)
    )
);
CREATE INDEX outbox_ready ON outbox (status, next_attempt_at, lease_until);

CREATE TABLE attempts (
    alert_key TEXT NOT NULL REFERENCES outbox(key),
    number INTEGER NOT NULL,
    token TEXT NOT NULL UNIQUE,
    worker TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    outcome TEXT NOT NULL CHECK (outcome IN (
        'started', 'ambiguous', 'delivered', 'retryable_failure', 'permanent_failure'
    )),
    receipt TEXT,
    PRIMARY KEY (alert_key, number)
);

-- The simulated receiver commits independently of the dispatcher's attempt.
CREATE TABLE receiver_inbox (
    id INTEGER PRIMARY KEY,
    alert_key TEXT NOT NULL REFERENCES outbox(key),
    channel TEXT NOT NULL,
    received_at TEXT NOT NULL,
    idempotency_key TEXT,
    UNIQUE (channel, idempotency_key)
);
