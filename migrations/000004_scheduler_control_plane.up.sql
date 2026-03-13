ALTER TABLE job_instances
    ADD COLUMN cancel_requested_at TIMESTAMPTZ,
    ADD COLUMN cancelled_at TIMESTAMPTZ;

CREATE UNIQUE INDEX ux_job_instances_scheduler_slot
    ON job_instances (job_definition_id, scheduled_at)
    WHERE trigger_source = 'scheduler';

CREATE INDEX idx_job_instances_running_recovery
    ON job_instances (status, heartbeat_at, started_at)
    WHERE status = 'running';
