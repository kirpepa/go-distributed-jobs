CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TABLE job_definitions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL UNIQUE,
    description TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL,
    queue TEXT NOT NULL DEFAULT 'default',
    schedule_type TEXT NOT NULL DEFAULT 'manual',
    schedule_expr TEXT,
    timezone TEXT NOT NULL DEFAULT 'UTC',
    payload_template JSONB NOT NULL DEFAULT '{}'::jsonb,
    config JSONB NOT NULL DEFAULT '{}'::jsonb,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    dedup_key_template TEXT,
    max_retries INTEGER NOT NULL DEFAULT 0 CHECK (max_retries >= 0),
    retry_backoff_seconds INTEGER NOT NULL DEFAULT 0 CHECK (retry_backoff_seconds >= 0),
    priority INTEGER NOT NULL DEFAULT 0,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    last_scheduled_at TIMESTAMPTZ,
    next_run_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT job_definitions_schedule_type_check
        CHECK (schedule_type IN ('manual', 'once', 'cron', 'interval'))
);

CREATE TABLE job_definition_dependencies (
    job_definition_id UUID NOT NULL REFERENCES job_definitions (id) ON DELETE CASCADE,
    depends_on_job_definition_id UUID NOT NULL REFERENCES job_definitions (id) ON DELETE CASCADE,
    condition_type TEXT NOT NULL DEFAULT 'success',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (job_definition_id, depends_on_job_definition_id),
    CONSTRAINT job_definition_dependencies_condition_type_check
        CHECK (condition_type IN ('success', 'completion')),
    CONSTRAINT job_definition_dependencies_not_self_check
        CHECK (job_definition_id <> depends_on_job_definition_id)
);

CREATE TABLE job_instances (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_definition_id UUID NOT NULL REFERENCES job_definitions (id) ON DELETE RESTRICT,
    idempotency_key TEXT,
    dedup_key TEXT,
    correlation_id TEXT,
    trigger_source TEXT NOT NULL DEFAULT 'scheduler',
    scheduled_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    heartbeat_at TIMESTAMPTZ,
    status TEXT NOT NULL DEFAULT 'pending',
    attempt INTEGER NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    max_attempts INTEGER NOT NULL DEFAULT 1 CHECK (max_attempts > 0),
    priority INTEGER NOT NULL DEFAULT 0,
    worker_id TEXT,
    lock_expires_at TIMESTAMPTZ,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    result JSONB NOT NULL DEFAULT '{}'::jsonb,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT job_instances_trigger_source_check
        CHECK (trigger_source IN ('api', 'scheduler', 'dependency', 'retry', 'manual', 'system')),
    CONSTRAINT job_instances_status_check
        CHECK (status IN ('pending', 'queued', 'running', 'succeeded', 'failed', 'cancelled', 'blocked', 'waiting_dependency'))
);

CREATE TABLE job_instance_dependencies (
    job_instance_id UUID NOT NULL REFERENCES job_instances (id) ON DELETE CASCADE,
    depends_on_job_instance_id UUID NOT NULL REFERENCES job_instances (id) ON DELETE CASCADE,
    status TEXT NOT NULL DEFAULT 'pending',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (job_instance_id, depends_on_job_instance_id),
    CONSTRAINT job_instance_dependencies_status_check
        CHECK (status IN ('pending', 'resolved', 'blocked')),
    CONSTRAINT job_instance_dependencies_not_self_check
        CHECK (job_instance_id <> depends_on_job_instance_id)
);

CREATE TABLE outbox (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type TEXT NOT NULL,
    aggregate_id UUID NOT NULL,
    event_type TEXT NOT NULL,
    topic TEXT NOT NULL,
    message_key TEXT,
    headers JSONB NOT NULL DEFAULT '{}'::jsonb,
    payload JSONB NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL DEFAULT 'pending',
    publish_after TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ,
    error_message TEXT,
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT outbox_status_check
        CHECK (status IN ('pending', 'published', 'failed'))
);

CREATE INDEX idx_job_definitions_active_next_run
    ON job_definitions (is_active, next_run_at)
    WHERE is_active = TRUE;

CREATE INDEX idx_job_instances_status_available_at
    ON job_instances (status, available_at, priority DESC, created_at)
    WHERE status IN ('pending', 'queued', 'waiting_dependency');

CREATE INDEX idx_job_instances_job_definition_created_at
    ON job_instances (job_definition_id, created_at DESC);

CREATE INDEX idx_job_instances_dedup_key
    ON job_instances (job_definition_id, dedup_key)
    WHERE dedup_key IS NOT NULL;

CREATE UNIQUE INDEX idx_job_instances_idempotency_key
    ON job_instances (job_definition_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX idx_job_definition_dependencies_depends_on
    ON job_definition_dependencies (depends_on_job_definition_id);

CREATE INDEX idx_job_instance_dependencies_status
    ON job_instance_dependencies (status, job_instance_id);

CREATE INDEX idx_job_instance_dependencies_depends_on
    ON job_instance_dependencies (depends_on_job_instance_id);

CREATE INDEX idx_outbox_pending_publish_after
    ON outbox (status, publish_after, created_at)
    WHERE status IN ('pending', 'failed');

CREATE INDEX idx_outbox_aggregate
    ON outbox (aggregate_type, aggregate_id, created_at DESC);

CREATE TRIGGER set_job_definitions_updated_at
    BEFORE UPDATE ON job_definitions
    FOR EACH ROW
    EXECUTE FUNCTION set_updated_at();

CREATE TRIGGER set_job_instances_updated_at
    BEFORE UPDATE ON job_instances
    FOR EACH ROW
    EXECUTE FUNCTION set_updated_at();

CREATE TRIGGER set_outbox_updated_at
    BEFORE UPDATE ON outbox
    FOR EACH ROW
    EXECUTE FUNCTION set_updated_at();
