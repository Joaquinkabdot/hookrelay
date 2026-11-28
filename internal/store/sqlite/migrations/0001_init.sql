-- Timestamps are Unix milliseconds (UTC); durations are microseconds.

CREATE TABLE endpoints (
    id            TEXT PRIMARY KEY,
    url           TEXT    NOT NULL,
    secret        TEXT    NOT NULL,
    event_types   TEXT    NOT NULL, -- JSON array of patterns
    max_in_flight INTEGER NOT NULL,
    created_at    INTEGER NOT NULL
);

CREATE TABLE events (
    id              TEXT PRIMARY KEY,
    type            TEXT    NOT NULL,
    payload         BLOB    NOT NULL,
    idempotency_key TEXT UNIQUE,
    fingerprint     TEXT    NOT NULL,
    created_at      INTEGER NOT NULL
);

CREATE TABLE deliveries (
    id              TEXT PRIMARY KEY,
    event_id        TEXT    NOT NULL REFERENCES events (id),
    endpoint_id     TEXT    NOT NULL REFERENCES endpoints (id),
    status          TEXT    NOT NULL CHECK (status IN ('pending', 'succeeded', 'dead')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL,
    lease_token     TEXT,
    last_error      TEXT    NOT NULL DEFAULT '',
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL
);

-- The dispatcher's hot query: due pending deliveries, oldest first.
CREATE INDEX deliveries_due ON deliveries (next_attempt_at, id) WHERE status = 'pending';
CREATE INDEX deliveries_event ON deliveries (event_id);
CREATE INDEX deliveries_lease ON deliveries (lease_token) WHERE lease_token IS NOT NULL;

CREATE TABLE attempts (
    id          TEXT PRIMARY KEY,
    delivery_id TEXT    NOT NULL REFERENCES deliveries (id),
    number      INTEGER NOT NULL,
    started_at  INTEGER NOT NULL,
    duration_us INTEGER NOT NULL,
    status_code INTEGER NOT NULL,
    error       TEXT    NOT NULL,
    UNIQUE (delivery_id, number)
);
