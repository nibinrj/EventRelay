-- V2: Dead-letter queue table and operational partial indexes

CREATE TABLE IF NOT EXISTS dead_letters (
    id               UUID        PRIMARY KEY,
    delivery_id      UUID        NOT NULL UNIQUE REFERENCES deliveries(id),
    event_id         UUID        NOT NULL REFERENCES events(id),
    subscriber_id    UUID        NOT NULL REFERENCES subscribers(id),
    tenant_id        TEXT        NOT NULL,
    reason           TEXT        NOT NULL,
    last_status_code INT         NULL,
    last_error       TEXT        NULL,
    replayed_at      TIMESTAMPTZ NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Outbox claiming: pending rows ordered by creation time.
CREATE INDEX IF NOT EXISTS idx_outbox_pending_claim
    ON outbox (created_at)
    WHERE status = 'pending';

-- Outbox stale lease recovery: processing rows ordered by lock time.
CREATE INDEX IF NOT EXISTS idx_outbox_processing_stale
    ON outbox (locked_at)
    WHERE status = 'processing';

-- Delivery claiming: pending rows ready to attempt.
CREATE INDEX IF NOT EXISTS idx_deliveries_pending_due
    ON deliveries (next_retry_at, created_at)
    WHERE status = 'pending';

-- Delivery lease recovery: in-flight rows with expired leases.
CREATE INDEX IF NOT EXISTS idx_deliveries_in_flight_expired
    ON deliveries (lease_until)
    WHERE status = 'in_flight';

-- Tenant delivery listing and status filtering.
CREATE INDEX IF NOT EXISTS idx_deliveries_tenant_created
    ON deliveries (tenant_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_deliveries_event_id
    ON deliveries (event_id);

-- Attempt history per delivery.
CREATE INDEX IF NOT EXISTS idx_delivery_attempts_delivery
    ON delivery_attempts (delivery_id, attempt_no);

-- Tenant DLQ listing (unreplayed first/filtered).
CREATE INDEX IF NOT EXISTS idx_dead_letters_tenant_created
    ON dead_letters (tenant_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_dead_letters_unreplayed
    ON dead_letters (tenant_id, created_at DESC)
    WHERE replayed_at IS NULL;

-- Active subscriber lookup by tenant for event fan-out.
CREATE INDEX IF NOT EXISTS idx_subscribers_active_tenant
    ON subscribers (tenant_id)
    WHERE active = TRUE;

-- Tenant event history listing.
CREATE INDEX IF NOT EXISTS idx_events_tenant_created
    ON events (tenant_id, created_at DESC);
