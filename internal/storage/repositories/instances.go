package repositories

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

type JobInstanceRepository struct {
	db DBTX
}

const jobInstanceSelectColumns = `
	id,
	job_definition_id,
	execution_group_id,
	status,
	trigger_source,
	scheduled_at,
	available_at,
	started_at,
	finished_at,
	heartbeat_at,
	attempt,
	max_attempts,
	payload,
	result,
	metadata,
	error_message,
	cancel_requested_at,
	cancelled_at,
	created_at,
	updated_at
`

type CreateJobInstanceParams struct {
	JobDefinitionID  string
	ExecutionGroupID string
	Status           domain.JobInstanceStatus
	TriggerSource    domain.JobTriggerSource
	ScheduledAt      time.Time
	AvailableAt      time.Time
	Attempt          int
	MaxAttempts      int
	Payload          []byte
	Metadata         []byte
}

type ListJobInstancesFilter struct {
	Status           *domain.JobInstanceStatus
	DefinitionID     *string
	ExecutionGroupID *string
	Limit            int
	Offset           int
}

func NewJobInstanceRepository(db DBTX) *JobInstanceRepository {
	return &JobInstanceRepository{db: db}
}

func (r *JobInstanceRepository) CreateManual(ctx context.Context, params CreateJobInstanceParams) (domain.JobInstance, error) {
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
		RETURNING
			` + jobInstanceSelectColumns + `
	`

	instance, err := scanJobInstance(
		r.db.QueryRow(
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
		),
	)
	if err != nil {
		return domain.JobInstance{}, fmt.Errorf("create job instance: %w", err)
	}

	return instance, nil
}

func (r *JobInstanceRepository) GetByID(ctx context.Context, id string) (domain.JobInstance, error) {
	const query = `
		SELECT
			` + jobInstanceSelectColumns + `
		FROM job_instances
		WHERE id = $1
	`

	instance, err := scanJobInstance(r.db.QueryRow(ctx, query, id))
	if err != nil {
		err = mapQueryError(err, domain.ErrJobInstanceNotFound)
		if err == domain.ErrJobInstanceNotFound {
			return domain.JobInstance{}, err
		}

		return domain.JobInstance{}, fmt.Errorf("get job instance by id: %w", err)
	}

	return instance, nil
}

func (r *JobInstanceRepository) List(ctx context.Context, filter ListJobInstancesFilter) ([]domain.JobInstance, error) {
	baseQuery := `
		SELECT
			` + jobInstanceSelectColumns + `
		FROM job_instances
	`

	args := make([]any, 0, 4)
	conditions := make([]string, 0, 2)

	if filter.Status != nil {
		args = append(args, string(*filter.Status))
		conditions = append(conditions, fmt.Sprintf("status = $%d", len(args)))
	}

	if filter.DefinitionID != nil {
		args = append(args, *filter.DefinitionID)
		conditions = append(conditions, fmt.Sprintf("job_definition_id = $%d", len(args)))
	}

	if filter.ExecutionGroupID != nil {
		args = append(args, *filter.ExecutionGroupID)
		conditions = append(conditions, fmt.Sprintf("execution_group_id = $%d", len(args)))
	}

	var query strings.Builder
	query.WriteString(baseQuery)

	if len(conditions) > 0 {
		query.WriteString(" WHERE ")
		query.WriteString(strings.Join(conditions, " AND "))
	}

	args = append(args, filter.Limit, filter.Offset)
	query.WriteString(fmt.Sprintf(" ORDER BY created_at DESC LIMIT $%d OFFSET $%d", len(args)-1, len(args)))

	rows, err := r.db.Query(ctx, query.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("list job instances: %w", err)
	}
	defer rows.Close()

	instances := make([]domain.JobInstance, 0, filter.Limit)
	for rows.Next() {
		instance, err := scanJobInstance(rows)
		if err != nil {
			return nil, fmt.Errorf("scan job instance: %w", err)
		}

		instances = append(instances, instance)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate job instances: %w", err)
	}

	return instances, nil
}

func scanJobInstance(row rowScanner) (domain.JobInstance, error) {
	var (
		id                pgtype.UUID
		definitionID      pgtype.UUID
		executionGroupID  pgtype.UUID
		status            string
		triggerSource     string
		startedAt         sql.NullTime
		finishedAt        sql.NullTime
		heartbeatAt       sql.NullTime
		payload           []byte
		result            []byte
		metadata          []byte
		errorMessage      sql.NullString
		cancelRequestedAt sql.NullTime
		cancelledAt       sql.NullTime
		instance          domain.JobInstance
	)

	if err := row.Scan(
		&id,
		&definitionID,
		&executionGroupID,
		&status,
		&triggerSource,
		&instance.ScheduledAt,
		&instance.AvailableAt,
		&startedAt,
		&finishedAt,
		&heartbeatAt,
		&instance.Attempt,
		&instance.MaxAttempts,
		&payload,
		&result,
		&metadata,
		&errorMessage,
		&cancelRequestedAt,
		&cancelledAt,
		&instance.CreatedAt,
		&instance.UpdatedAt,
	); err != nil {
		return domain.JobInstance{}, err
	}

	instance.ID = scanUUID(id)
	instance.JobDefinitionID = scanUUID(definitionID)
	instance.ExecutionGroupID = scanUUID(executionGroupID)
	instance.Status = domain.JobInstanceStatus(status)
	instance.TriggerSource = domain.JobTriggerSource(triggerSource)
	instance.StartedAt = nullableTime(startedAt)
	instance.FinishedAt = nullableTime(finishedAt)
	instance.HeartbeatAt = nullableTime(heartbeatAt)
	instance.Payload = cloneJSON(payload)
	instance.Result = cloneJSON(result)
	instance.Metadata = cloneJSON(metadata)
	instance.ErrorMessage = nullableString(errorMessage)
	instance.CancelRequestedAt = nullableTime(cancelRequestedAt)
	instance.CancelledAt = nullableTime(cancelledAt)

	return instance, nil
}
