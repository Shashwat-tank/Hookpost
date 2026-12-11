-- Hookpost schema. Applied on boot; every statement is idempotent.

CREATE TABLE IF NOT EXISTS endpoints (
    seq                        BIGSERIAL UNIQUE,
    id                         TEXT PRIMARY KEY,
    url                        TEXT NOT NULL,
    description                TEXT NOT NULL DEFAULT '',
    -- Event type filters such as 'order.paid' or 'order.*'. Empty means every event.
    event_types                TEXT[] NOT NULL DEFAULT '{}',
    secret                     TEXT NOT NULL,
    -- After a rotation the old secret keeps signing (alongside the new one) until it expires,
    -- so receivers can switch over without dropping deliveries.
    previous_secret            TEXT,
    previous_secret_expires_at TIMESTAMPTZ,
    enabled                    BOOLEAN NOT NULL DEFAULT TRUE,
    disabled_reason            TEXT NOT NULL DEFAULT '',
    consecutive_failures       INT NOT NULL DEFAULT 0,
    last_success_at            TIMESTAMPTZ,
    created_at                 TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at                 TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS events (
    seq        BIGSERIAL UNIQUE,
    id         TEXT PRIMARY KEY,
    type       TEXT NOT NULL,
    payload    JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS events_type_idx ON events (type, seq DESC);

-- Transactional outbox: deliveries are inserted in the same DB transaction as their event,
-- so an accepted event is never lost and a rolled-back one is never sent.
CREATE TABLE IF NOT EXISTS deliveries (
    seq              BIGSERIAL UNIQUE,
    id               TEXT PRIMARY KEY,
    event_id         TEXT NOT NULL REFERENCES events(id),
    endpoint_id      TEXT NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
    status           TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'succeeded', 'failed')),
    attempts         INT NOT NULL DEFAULT 0,
    next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_status_code INT,
    last_error       TEXT NOT NULL DEFAULT '',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS deliveries_due_idx ON deliveries (next_attempt_at) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS deliveries_event_idx ON deliveries (event_id);
CREATE INDEX IF NOT EXISTS deliveries_endpoint_idx ON deliveries (endpoint_id, seq DESC);

-- One row per HTTP attempt: the audit trail behind every retry.
CREATE TABLE IF NOT EXISTS attempts (
    id            BIGSERIAL PRIMARY KEY,
    delivery_id   TEXT NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
    attempt       INT NOT NULL,
    status_code   INT,
    error         TEXT NOT NULL DEFAULT '',
    duration_ms   INT NOT NULL,
    response_body TEXT NOT NULL DEFAULT '',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS attempts_delivery_idx ON attempts (delivery_id, id);
CREATE INDEX IF NOT EXISTS attempts_created_idx ON attempts (created_at);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    api_key       TEXT NOT NULL,
    key           TEXT NOT NULL,
    request_hash  TEXT NOT NULL,
    status        TEXT NOT NULL CHECK (status IN ('in_progress', 'done')),
    response_code INT,
    response_body BYTEA,
    locked_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (api_key, key)
);
