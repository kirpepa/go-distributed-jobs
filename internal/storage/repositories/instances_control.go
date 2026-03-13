package repositories

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

func (r *JobInstanceRepository) CreateScheduled(ctx context.Context, params CreateJobInstanceParams) (domain.JobInstance, bool, error) {
	const query = `
		INSERT INTO job_instances (
			job_definition_id,
			execution_group_id,
			status,
			trigger_source,
			scheduled_at,
			available_at,
			attempt,
			max_attempts,
			payload,
			metadata
		) VALUES (
			$1,
			$2,
			$3,
			$4,
			$5,
			$6,
			$7,
			$8,
			$9::jsonb,
			$10::jsonb
		)
		ON CONFLICT DO NOTHING
		RETURNING
			` + jobInstanceSelectColumns + `
	`

	instance, err := scanJobInstance(r.db.QueryRow(
		ctx,
		query,
		params.JobDefinitionID,
		params.ExecutionGroupID,
		string(params.Status),
		string(params.TriggerSource),
		params.ScheduledAt,
		params.AvailableAt,
		params.Attempt,
		params.MaxAttempts,
		params.Payload,
		params.Metadata,
	))
	if err == nil {
		return instance, true, nil
	}
	if err != pgx.ErrNoRows {
		return domain.JobInstance{}, false, fmt.Errorf("create scheduled job instance: %w", err)
	}

	return domain.JobInstance{}, false, nil
}

func (r *JobInstanceRepository) CancelBeforeStart(ctx context.Context, id string, cancelledAt time.Time) (domain.JobInstance, bool, error) {
	const query = `
		UPDATE job_instances
		SET
			status = 'cancelled',
			cancelled_at = $2,
			finished_at = $2,
			heartbeat_at = NULL
		WHERE id = $1
		  AND status IN ('pending', 'queued', 'blocked', 'waiting_dependency')
		RETURNING
			` + jobInstanceSelectColumns + `
	`

	instance, err := scanJobInstance(r.db.QueryRow(ctx, query, id, cancelledAt))
	if err == nil {
		return instance, true, nil
	}
	if err != pgx.ErrNoRows {
		return domain.JobInstance{}, false, fmt.Errorf("cancel job instance before start: %w", err)
	}

	instance, err = r.GetByID(ctx, id)
	if err != nil {
		return domain.JobInstance{}, false, err
	}

	return instance, false, nil
}

func (r *JobInstanceRepository) RequestCancelRunning(ctx context.Context, id string, requestedAt time.Time) (domain.JobInstance, bool, error) {
	const query = `
		UPDATE job_instances
		SET cancel_requested_at = COALESCE(cancel_requested_at, $2)
		WHERE id = $1
		  AND status = 'running'
		RETURNING
			` + jobInstanceSelectColumns + `
	`

	instance, err := scanJobInstance(r.db.QueryRow(ctx, query, id, requestedAt))
	if err == nil {
		return instance, true, nil
	}
	if err != pgx.ErrNoRows {
		return domain.JobInstance{}, false, fmt.Errorf("request cancel running job instance: %w", err)
	}

	instance, err = r.GetByID(ctx, id)
	if err != nil {
		return domain.JobInstance{}, false, err
	}

	return instance, false, nil
}

func (r *JobInstanceRepository) TouchHeartbeat(ctx context.Context, id string, heartbeatAt time.Time) error {
	const query = `
		UPDATE job_instances
		SET heartbeat_at = $2
		WHERE id = $1
		  AND status = 'running'
	`

	if _, err := r.db.Exec(ctx, query, id, heartbeatAt); err != nil {
		return fmt.Errorf("touch job instance heartbeat: %w", err)
	}

	return nil
}

func (r *JobInstanceRepository) CompleteReadyInstance(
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
		  AND status IN ('pending', 'queued')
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
		return domain.JobInstance{}, false, fmt.Errorf("complete ready job instance: %w", err)
	}

	instance, err = r.GetByID(ctx, id)
	if err != nil {
		return domain.JobInstance{}, false, err
	}

	return instance, false, nil
}

func (r *JobInstanceRepository) RescheduleReadyInstance(
	ctx context.Context,
	id string,
	availableAt time.Time,
) (domain.JobInstance, bool, error) {
	const query = `
		UPDATE job_instances
		SET
			status = 'pending',
			available_at = $2,
			started_at = NULL,
			finished_at = NULL,
			heartbeat_at = NULL,
			result = '{}'::jsonb,
			error_message = NULL
		WHERE id = $1
		  AND status IN ('pending', 'queued')
		RETURNING
			` + jobInstanceSelectColumns + `
	`

	instance, err := scanJobInstance(r.db.QueryRow(ctx, query, id, availableAt))
	if err == nil {
		return instance, true, nil
	}
	if err != pgx.ErrNoRows {
		return domain.JobInstance{}, false, fmt.Errorf("reschedule ready job instance: %w", err)
	}

	instance, err = r.GetByID(ctx, id)
	if err != nil {
		return domain.JobInstance{}, false, err
	}

	return instance, false, nil
}

func (r *JobInstanceRepository) RequeueAfterFailure(
	ctx context.Context,
	id string,
	availableAt time.Time,
	errorMessage string,
) (domain.JobInstance, bool, error) {
	const query = `
		UPDATE job_instances
		SET
			status = 'pending',
			available_at = $2,
			started_at = NULL,
			finished_at = NULL,
			heartbeat_at = NULL,
			result = '{}'::jsonb,
			error_message = $3
		WHERE id = $1
		  AND status = 'running'
		  AND cancel_requested_at IS NULL
		RETURNING
			` + jobInstanceSelectColumns + `
	`

	instance, err := scanJobInstance(r.db.QueryRow(ctx, query, id, availableAt, errorMessage))
	if err == nil {
		return instance, true, nil
	}
	if err != pgx.ErrNoRows {
		return domain.JobInstance{}, false, fmt.Errorf("requeue failed job instance: %w", err)
	}

	instance, err = r.GetByID(ctx, id)
	if err != nil {
		return domain.JobInstance{}, false, err
	}

	return instance, false, nil
}

func (r *JobInstanceRepository) ListRecoverableRunning(
	ctx context.Context,
	defaultTimeoutSeconds int,
	limit int,
) ([]domain.JobInstance, error) {
	const query = `
		SELECT
			ji.id,
			ji.job_definition_id,
			ji.status,
			ji.trigger_source,
			ji.scheduled_at,
			ji.available_at,
			ji.started_at,
			ji.finished_at,
			ji.heartbeat_at,
			ji.attempt,
			ji.max_attempts,
			ji.payload,
			ji.result,
			ji.metadata,
			ji.error_message,
			ji.cancel_requested_at,
			ji.cancelled_at,
			ji.created_at,
			ji.updated_at
		FROM job_instances AS ji
		JOIN job_definitions AS jd
		  ON jd.id = ji.job_definition_id
		WHERE ji.status = 'running'
		  AND COALESCE(ji.heartbeat_at, ji.started_at) IS NOT NULL
		  AND COALESCE(ji.heartbeat_at, ji.started_at) <= NOW() - make_interval(secs => GREATEST(COALESCE(jd.timeout_seconds, $1), 1))
		ORDER BY COALESCE(ji.heartbeat_at, ji.started_at) ASC
		LIMIT $2
	`

	rows, err := r.db.Query(ctx, query, defaultTimeoutSeconds, limit)
	if err != nil {
		return nil, fmt.Errorf("list recoverable running job instances: %w", err)
	}
	defer rows.Close()

	instances := make([]domain.JobInstance, 0, limit)
	for rows.Next() {
		instance, err := scanJobInstance(rows)
		if err != nil {
			return nil, fmt.Errorf("scan recoverable running job instance: %w", err)
		}

		instances = append(instances, instance)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate recoverable running job instances: %w", err)
	}

	return instances, nil
}
