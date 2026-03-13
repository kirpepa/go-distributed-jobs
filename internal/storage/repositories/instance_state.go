package repositories

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

func (r *JobInstanceRepository) MarkQueued(ctx context.Context, id string) (domain.JobInstance, bool, error) {
	const query = `
		UPDATE job_instances
		SET status = 'queued'
		WHERE id = $1
		  AND status = 'pending'
		RETURNING
			` + jobInstanceSelectColumns + `
	`

	instance, err := scanJobInstance(r.db.QueryRow(ctx, query, id))
	if err == nil {
		return instance, true, nil
	}
	if err != pgx.ErrNoRows {
		return domain.JobInstance{}, false, fmt.Errorf("mark job instance queued: %w", err)
	}

	instance, err = r.GetByID(ctx, id)
	if err != nil {
		return domain.JobInstance{}, false, err
	}

	return instance, false, nil
}

func (r *JobInstanceRepository) StartExecution(ctx context.Context, id string, startedAt time.Time) (domain.JobInstance, bool, error) {
	const query = `
		UPDATE job_instances
		SET
			status = 'running',
			started_at = $2,
			heartbeat_at = $2,
			attempt = attempt + 1,
			error_message = NULL
		WHERE id = $1
		  AND status IN ('pending', 'queued')
		RETURNING
			` + jobInstanceSelectColumns + `
	`

	instance, err := scanJobInstance(r.db.QueryRow(ctx, query, id, startedAt))
	if err == nil {
		return instance, true, nil
	}
	if err != pgx.ErrNoRows {
		return domain.JobInstance{}, false, fmt.Errorf("start job instance execution: %w", err)
	}

	instance, err = r.GetByID(ctx, id)
	if err != nil {
		return domain.JobInstance{}, false, err
	}

	return instance, false, nil
}

func (r *JobInstanceRepository) CompleteExecution(
	ctx context.Context,
	id string,
	status domain.JobInstanceStatus,
	result []byte,
	errorMessage *string,
	finishedAt time.Time,
) (domain.JobInstance, bool, error) {
	const query = `
		UPDATE job_instances
		SET
			status = $2,
			result = $3::jsonb,
			error_message = $4,
			finished_at = $5,
			heartbeat_at = NULL,
			cancelled_at = CASE
				WHEN $2 = 'cancelled' THEN $5
				ELSE cancelled_at
			END
		WHERE id = $1
		  AND status = 'running'
		RETURNING
			` + jobInstanceSelectColumns + `
	`

	instance, err := scanJobInstance(r.db.QueryRow(
		ctx,
		query,
		id,
		string(status),
		result,
		nullString(errorMessage),
		finishedAt,
	))
	if err == nil {
		return instance, true, nil
	}
	if err != pgx.ErrNoRows {
		return domain.JobInstance{}, false, fmt.Errorf("complete job instance execution: %w", err)
	}

	instance, err = r.GetByID(ctx, id)
	if err != nil {
		return domain.JobInstance{}, false, err
	}

	return instance, false, nil
}
