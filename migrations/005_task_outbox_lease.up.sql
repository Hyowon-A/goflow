BEGIN;

-- A publishing event belongs to claim_token until lease_expires_at. A NULL lease
-- (claimed before this migration) counts as expired.
ALTER TABLE task_outbox_events
    ADD COLUMN lease_expires_at TIMESTAMPTZ,
    ADD COLUMN claim_token UUID;

CREATE INDEX idx_task_outbox_events_publishing
    ON task_outbox_events (lease_expires_at)
    WHERE status = 'publishing';

COMMIT;
