package repositories

import (
	"context"
	"fmt"
	"time"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

func (r *DefinitionRepository) ListPlannableCronDefinitions(ctx context.Context, now time.Time, limit int) ([]domain.JobDefinition, error) {
	const query = `
		SELECT
			id,
			name,
			kind,
			payload_template,
			schedule_expr,
			max_retries,
			retry_backoff_seconds,
			timeout_seconds,
			dedup_key_template,
			rate_limit_per_minute,
			is_active,
			last_scheduled_at,
			next_run_at,
			created_at,
			updated_at
		FROM job_definitions
		WHERE is_active = TRUE
		  AND schedule_type = 'cron'
		  AND schedule_expr IS NOT NULL
		  AND NOT EXISTS (
			SELECT 1
			FROM job_definition_dependencies AS deps
			WHERE deps.job_definition_id = job_definitions.id
		  )
		  AND (next_run_at IS NULL OR next_run_at <= $1)
		ORDER BY COALESCE(next_run_at, created_at) ASC
		LIMIT $2
	`

	rows, err := r.db.Query(ctx, query, now, limit)
	if err != nil {
		return nil, fmt.Errorf("list plannable cron definitions: %w", err)
	}
	defer rows.Close()

	definitions := make([]domain.JobDefinition, 0, limit)
	for rows.Next() {
		definition, err := scanJobDefinition(rows)
		if err != nil {
			return nil, fmt.Errorf("scan plannable cron definition: %w", err)
		}

		definitions = append(definitions, definition)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate plannable cron definitions: %w", err)
	}

	return definitions, nil
}

func (r *DefinitionRepository) UpdateScheduleCursor(
	ctx context.Context,
	id string,
	lastScheduledAt *time.Time,
	nextRunAt time.Time,
) error {
	const query = `
		UPDATE job_definitions
		SET
			last_scheduled_at = $2,
			next_run_at = $3
		WHERE id = $1
	`

	if _, err := r.db.Exec(ctx, query, id, nullTime(lastScheduledAt), nextRunAt); err != nil {
		return fmt.Errorf("update job definition schedule cursor: %w", err)
	}

	return nil
}
