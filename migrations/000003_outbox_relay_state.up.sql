ALTER TABLE outbox
    DROP CONSTRAINT IF EXISTS outbox_status_check,
    ADD COLUMN claimed_at TIMESTAMPTZ,
    ADD COLUMN claimed_by TEXT;

ALTER TABLE outbox
    ADD CONSTRAINT outbox_status_check
        CHECK (status IN ('pending', 'publishing', 'published', 'failed'));

DROP INDEX IF EXISTS idx_outbox_pending_publish_after;

CREATE INDEX idx_outbox_relay_claim
    ON outbox (status, publish_after, claimed_at, created_at)
    WHERE status IN ('pending', 'publishing');
