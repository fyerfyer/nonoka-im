-- +goose Up
-- Durable fallback queue for audit_events inserts. A sensitive business
-- action that already committed must not fail because the audit insert did;
-- the relay drains this table into audit_events with bounded retries.
CREATE TABLE IF NOT EXISTS audit_outbox (
    id bigserial PRIMARY KEY,
    payload jsonb NOT NULL,
    attempts int NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    locked_until timestamptz,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_audit_outbox_due ON audit_outbox (next_attempt_at);

-- +goose Down
DROP TABLE IF EXISTS audit_outbox;
