ALTER TABLE job_definitions
    DROP COLUMN IF EXISTS rate_limit_per_minute,
    DROP COLUMN IF EXISTS timeout_seconds;
