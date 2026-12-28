BEGIN;

DROP INDEX idx_task_outbox_events_publishing;

ALTER TABLE task_outbox_events
    DROP COLUMN claim_token,
    DROP COLUMN lease_expires_at;

COMMIT;
