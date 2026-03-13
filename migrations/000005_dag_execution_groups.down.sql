DROP INDEX IF EXISTS idx_job_instance_dependencies_parent_status;
DROP INDEX IF EXISTS idx_job_instances_execution_group_status_available;
DROP INDEX IF EXISTS idx_job_instances_execution_group_created_at;

ALTER TABLE job_instances
    DROP COLUMN IF EXISTS execution_group_id;
