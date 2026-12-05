
CREATE TABLE IF NOT EXISTS medicines (
    medicine_id BIGSERIAL PRIMARY KEY,
    name VARCHAR(64) NOT NULL,
    manufacturer VARCHAR(64) NOT NULL,
    description VARCHAR(256) NOT NULL,
    dosage_form VARCHAR(64) NOT NULL,
    active_substance VARCHAR(128),
    is_active BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS idempotency_records (
    idempotency_key VARCHAR(255) PRIMARY KEY,
    request_hash VARCHAR(64) NOT NULL,
    response_status INTEGER NOT NULL,
    response_body JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS outbox_events (
    event_id UUID PRIMARY KEY,
    topic VARCHAR(128) NOT NULL,
    message_key VARCHAR(128) NOT NULL,
    event_body JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_medicines_name
    ON medicines (name);

CREATE INDEX IF NOT EXISTS idx_medicines_manufacturer
    ON medicines (manufacturer);

CREATE INDEX IF NOT EXISTS idx_medicines_active_substance
    ON medicines (active_substance);

CREATE INDEX IF NOT EXISTS idx_outbox_events_unpublished
    ON outbox_events (created_at)
    WHERE published_at IS NULL;
