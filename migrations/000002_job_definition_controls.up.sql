ALTER TABLE job_definitions
    ADD COLUMN timeout_seconds INTEGER CHECK (timeout_seconds > 0),
    ADD COLUMN rate_limit_per_minute INTEGER CHECK (rate_limit_per_minute > 0);
