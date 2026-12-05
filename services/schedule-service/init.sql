
CREATE TABLE IF NOT EXISTS schedule_entries (
    schedule_entry_id BIGSERIAL PRIMARY KEY,
    prescription_id BIGINT NOT NULL,
    patient_id BIGINT NOT NULL,
    medicine_id BIGINT NOT NULL,
    scheduled_at TIMESTAMPTZ NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'scheduled',
    taken_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT schedule_entries_status_check
        CHECK (status IN ('scheduled', 'taken', 'missed', 'cancelled'))
);

CREATE INDEX IF NOT EXISTS idx_schedule_entries_patient_id
    ON schedule_entries(patient_id);

CREATE INDEX IF NOT EXISTS idx_schedule_entries_prescription_id
    ON schedule_entries(prescription_id);

CREATE INDEX IF NOT EXISTS idx_schedule_entries_scheduled_at
    ON schedule_entries(scheduled_at);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS outbox_events (
    event_id UUID PRIMARY KEY,
    topic VARCHAR(100) NOT NULL,
    message_key VARCHAR(100) NOT NULL,
    event JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    published_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_schedule_outbox_unpublished
    ON outbox_events(created_at)
    WHERE published_at IS NULL;
