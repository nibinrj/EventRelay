-- V1: Core EventRelay schema

CREATE TABLE IF NOT EXISTS events (
    id              UUID        PRIMARY KEY,
    tenant_id       TEXT        NOT NULL,
    idempotency_key TEXT        NULL,
    request_hash    BYTEA       NULL,
    response_status INT         NOT NULL DEFAULT 202,
    response_body   JSONB       NOT NULL,
    event_type      TEXT        NOT NULL,
    payload         JSONB       NOT NULL,
    traceparent     TEXT        NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Enforce per-tenant idempotency when an idempotency key is provided.
CREATE UNIQUE INDEX IF NOT EXISTS idx_events_tenant_idempotency
    ON events (tenant_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS subscribers (
    id                          UUID        PRIMARY KEY,
    tenant_id                   TEXT        NOT NULL,
    name                        TEXT        NOT NULL,
    url                         TEXT        NOT NULL,
    secret_encrypted            BYTEA       NOT NULL,
    previous_secret_encrypted   BYTEA       NULL,
    secret_rotated_at           TIMESTAMPTZ NULL,
    previous_secret_expires_at  TIMESTAMPTZ NULL,
    event_patterns              TEXT[]      NOT NULL,
    max_in_flight               INT         NOT NULL DEFAULT 16 CHECK (max_in_flight > 0),
    timeout_ms                  INT         NOT NULL DEFAULT 5000 CHECK (timeout_ms > 0),
    active                      BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS outbox (
    id           UUID        PRIMARY KEY,
    event_id     UUID        NOT NULL REFERENCES events(id),
    tenant_id    TEXT        NOT NULL,
    topic        TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    traceparent  TEXT        NOT NULL DEFAULT '',
    status       TEXT        NOT NULL CHECK (status IN ('pending', 'processing', 'published')),
    locked_by    TEXT        NULL,
    locked_at    TIMESTAMPTZ NULL,
    published_at TIMESTAMPTZ NULL,
    attempts     INT         NOT NULL DEFAULT 0,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS deliveries (
    id               UUID        PRIMARY KEY,
    event_id         UUID        NOT NULL REFERENCES events(id),
    subscriber_id    UUID        NOT NULL REFERENCES subscribers(id),
    tenant_id        TEXT        NOT NULL,
    status           TEXT        NOT NULL CHECK (status IN ('pending', 'in_flight', 'delivered', 'dead')),
    attempt_count    INT         NOT NULL DEFAULT 0,
    max_attempts     INT         NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    next_retry_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    lease_owner      TEXT        NULL,
    lease_until      TIMESTAMPTZ NULL,
    last_error       TEXT        NULL,
    last_status_code INT         NULL,
    delivered_at     TIMESTAMPTZ NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_deliveries_event_subscriber UNIQUE (event_id, subscriber_id)
);

CREATE TABLE IF NOT EXISTS delivery_attempts (
    id            UUID        PRIMARY KEY,
    delivery_id   UUID        NOT NULL REFERENCES deliveries(id),
    attempt_no    INT         NOT NULL,
    status_code   INT         NULL,
    latency_ms    INT         NOT NULL,
    error_message TEXT        NULL,
    attempted_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
