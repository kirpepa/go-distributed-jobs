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

type DefinitionRepository struct {
	db DBTX
}

type CreateJobDefinitionParams struct {
	Name               string
	JobType            domain.JobType
	Payload            []byte
	ScheduleType       string
	CronExpression     *string
	NextRunAt          *time.Time
	MaxRetries         int
	RetryBackoffSec    int
	TimeoutSec         *int
	DedupKeyTemplate   *string
	RateLimitPerMinute *int
	IsActive           bool
}

type UpdateJobDefinitionParams struct {
	ID                 string
	Name               string
	Payload            []byte
	ScheduleType       string
	CronExpression     *string
	ResetSchedule      bool
	NextRunAt          *time.Time
	MaxRetries         int
	RetryBackoffSec    int
	TimeoutSec         *int
	DedupKeyTemplate   *string
	RateLimitPerMinute *int
	IsActive           bool
}

type ListDefinitionsFilter struct {
	IsActive *bool
	RootOnly bool
	Limit    int
	Offset   int
}

func NewDefinitionRepository(db DBTX) *DefinitionRepository {
	return &DefinitionRepository{db: db}
}

func (r *DefinitionRepository) Create(ctx context.Context, params CreateJobDefinitionParams) (domain.JobDefinition, error) {
	const query = `
		INSERT INTO job_definitions (
			name,
			kind,
			schedule_type,
			schedule_expr,
			next_run_at,
			payload_template,
			dedup_key_template,
			max_retries,
			retry_backoff_seconds,
			timeout_seconds,
			rate_limit_per_minute,
			is_active
		) VALUES (
			$1,
			$2,
			$3,
			$4,
			$5,
			$6::jsonb,
			$7,
			$8,
			$9,
			$10,
			$11,
			$12
		)
		RETURNING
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
	`

	definition, err := scanJobDefinition(
		r.db.QueryRow(
			ctx,
			query,
			params.Name,
			string(params.JobType),
			params.ScheduleType,
			nullString(params.CronExpression),
			nullTime(params.NextRunAt),
			params.Payload,
			nullString(params.DedupKeyTemplate),
			params.MaxRetries,
			params.RetryBackoffSec,
			nullInt(params.TimeoutSec),
			nullInt(params.RateLimitPerMinute),
			params.IsActive,
		),
	)
	if err != nil {
		if isUniqueViolation(err) {
			return domain.JobDefinition{}, domain.ErrJobDefinitionConflict
		}

		return domain.JobDefinition{}, fmt.Errorf("create job definition: %w", err)
	}

	return definition, nil
}

func (r *DefinitionRepository) GetByID(ctx context.Context, id string) (domain.JobDefinition, error) {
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
		WHERE id = $1
	`

	definition, err := scanJobDefinition(r.db.QueryRow(ctx, query, id))
	if err != nil {
		err = mapQueryError(err, domain.ErrJobDefinitionNotFound)
		if err == domain.ErrJobDefinitionNotFound {
			return domain.JobDefinition{}, err
		}

		return domain.JobDefinition{}, fmt.Errorf("get job definition by id: %w", err)
	}

	return definition, nil
}

func (r *DefinitionRepository) Update(ctx context.Context, params UpdateJobDefinitionParams) (domain.JobDefinition, error) {
	const query = `
		UPDATE job_definitions
		SET
			name = $2,
			payload_template = $3::jsonb,
			schedule_type = $4,
			schedule_expr = $5,
			next_run_at = CASE
				WHEN $6 THEN $7
				ELSE next_run_at
			END,
			last_scheduled_at = CASE
				WHEN $6 THEN NULL
				ELSE last_scheduled_at
			END,
			max_retries = $8,
			retry_backoff_seconds = $9,
			timeout_seconds = $10,
			dedup_key_template = $11,
			rate_limit_per_minute = $12,
			is_active = $13
		WHERE id = $1
		RETURNING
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
	`

	definition, err := scanJobDefinition(
		r.db.QueryRow(
			ctx,
			query,
			params.ID,
			params.Name,
			params.Payload,
			params.ScheduleType,
			nullString(params.CronExpression),
			params.ResetSchedule,
			nullTime(params.NextRunAt),
			params.MaxRetries,
			params.RetryBackoffSec,
			nullInt(params.TimeoutSec),
			nullString(params.DedupKeyTemplate),
			nullInt(params.RateLimitPerMinute),
			params.IsActive,
		),
	)
	if err != nil {
		err = mapQueryError(err, domain.ErrJobDefinitionNotFound)
		if err == domain.ErrJobDefinitionNotFound {
			return domain.JobDefinition{}, err
		}
		if isUniqueViolation(err) {
			return domain.JobDefinition{}, domain.ErrJobDefinitionConflict
		}

		return domain.JobDefinition{}, fmt.Errorf("update job definition: %w", err)
	}

	return definition, nil
}

func (r *DefinitionRepository) List(ctx context.Context, filter ListDefinitionsFilter) ([]domain.JobDefinition, error) {
	baseQuery := `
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
	`

	args := make([]any, 0, 4)
	conditions := make([]string, 0, 2)

	if filter.IsActive != nil {
		args = append(args, *filter.IsActive)
		conditions = append(conditions, fmt.Sprintf("is_active = $%d", len(args)))
	}

	if filter.RootOnly {
		conditions = append(conditions, `NOT EXISTS (
			SELECT 1
			FROM job_definition_dependencies AS deps
			WHERE deps.job_definition_id = job_definitions.id
		)`)
	}

	var queryBuilder strings.Builder
	queryBuilder.WriteString(baseQuery)
	if len(conditions) > 0 {
		queryBuilder.WriteString(" WHERE ")
		queryBuilder.WriteString(strings.Join(conditions, " AND "))
	}

	args = append(args, filter.Limit, filter.Offset)
	queryBuilder.WriteString(fmt.Sprintf(" ORDER BY created_at DESC LIMIT $%d OFFSET $%d", len(args)-1, len(args)))

	rows, err := r.db.Query(ctx, queryBuilder.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("list job definitions: %w", err)
	}
	defer rows.Close()

	items := make([]domain.JobDefinition, 0, filter.Limit)
	for rows.Next() {
		definition, err := scanJobDefinition(rows)
		if err != nil {
			return nil, fmt.Errorf("scan job definition: %w", err)
		}

		items = append(items, definition)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate job definitions: %w", err)
	}

	return items, nil
}

func scanJobDefinition(row rowScanner) (domain.JobDefinition, error) {
	var (
		id                 pgtype.UUID
		jobType            string
		payload            []byte
		cronExpression     sql.NullString
		timeoutSec         sql.NullInt32
		dedupKeyTemplate   sql.NullString
		rateLimitPerMinute sql.NullInt32
		lastScheduledAt    sql.NullTime
		nextRunAt          sql.NullTime
		definition         domain.JobDefinition
	)

	if err := row.Scan(
		&id,
		&definition.Name,
		&jobType,
		&payload,
		&cronExpression,
		&definition.MaxRetries,
		&definition.RetryBackoffSec,
		&timeoutSec,
		&dedupKeyTemplate,
		&rateLimitPerMinute,
		&definition.IsActive,
		&lastScheduledAt,
		&nextRunAt,
		&definition.CreatedAt,
		&definition.UpdatedAt,
	); err != nil {
		return domain.JobDefinition{}, err
	}

	definition.ID = scanUUID(id)
	definition.JobType = domain.JobType(jobType)
	definition.Payload = cloneJSON(payload)
	definition.CronExpression = nullableString(cronExpression)
	definition.TimeoutSec = nullableInt(timeoutSec)
	definition.DedupKeyTemplate = nullableString(dedupKeyTemplate)
	definition.RateLimitPerMinute = nullableInt(rateLimitPerMinute)
	definition.LastScheduledAt = nullableTime(lastScheduledAt)
	definition.NextRunAt = nullableTime(nextRunAt)

	return definition, nil
}
