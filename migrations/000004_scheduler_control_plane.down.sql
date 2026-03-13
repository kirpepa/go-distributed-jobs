DROP INDEX IF EXISTS idx_job_instances_running_recovery;

DROP INDEX IF EXISTS ux_job_instances_scheduler_slot;

ALTER TABLE job_instances
    DROP COLUMN IF EXISTS cancelled_at,
    DROP COLUMN IF EXISTS cancel_requested_at;
