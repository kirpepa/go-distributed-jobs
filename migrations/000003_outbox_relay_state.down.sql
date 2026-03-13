DROP INDEX IF EXISTS idx_outbox_relay_claim;

ALTER TABLE outbox
    DROP CONSTRAINT IF EXISTS outbox_status_check;

UPDATE outbox
SET status = 'pending'
WHERE status = 'publishing';

ALTER TABLE outbox
    ADD CONSTRAINT outbox_status_check
        CHECK (status IN ('pending', 'published', 'failed'));

ALTER TABLE outbox
    DROP COLUMN IF EXISTS claimed_by,
    DROP COLUMN IF EXISTS claimed_at;

CREATE INDEX idx_outbox_pending_publish_after
    ON outbox (status, publish_after, created_at)
    WHERE status IN ('pending', 'failed');
