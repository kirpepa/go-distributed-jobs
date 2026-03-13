ALTER TABLE job_instances
    ADD COLUMN execution_group_id UUID;

UPDATE job_instances
SET execution_group_id = gen_random_uuid()
WHERE execution_group_id IS NULL;

ALTER TABLE job_instances
    ALTER COLUMN execution_group_id SET NOT NULL;

CREATE INDEX idx_job_instances_execution_group_created_at
    ON job_instances (execution_group_id, created_at DESC);

CREATE INDEX idx_job_instances_execution_group_status_available
    ON job_instances (execution_group_id, status, available_at, created_at DESC);

CREATE INDEX idx_job_instance_dependencies_parent_status
    ON job_instance_dependencies (depends_on_job_instance_id, status, job_instance_id);
