package repositories

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

func (r *DefinitionRepository) ListAllDependencies(ctx context.Context) ([]domain.DefinitionDependency, error) {
	const query = `
		SELECT
			job_definition_id,
			depends_on_job_definition_id,
			created_at
		FROM job_definition_dependencies
		ORDER BY created_at ASC
	`

	rows, err := r.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("list definition dependencies: %w", err)
	}
	defer rows.Close()

	items := make([]domain.DefinitionDependency, 0)
	for rows.Next() {
		var dependency domain.DefinitionDependency
		if err := rows.Scan(&dependency.JobDefinitionID, &dependency.DependsOnJobDefinitionID, &dependency.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan definition dependency: %w", err)
		}

		items = append(items, dependency)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate definition dependencies: %w", err)
	}

	return items, nil
}

func (r *DefinitionRepository) ListParentDefinitionIDs(ctx context.Context, childDefinitionID string) ([]string, error) {
	const query = `
		SELECT depends_on_job_definition_id
		FROM job_definition_dependencies
		WHERE job_definition_id = $1
		ORDER BY depends_on_job_definition_id ASC
	`

	rows, err := r.db.Query(ctx, query, childDefinitionID)
	if err != nil {
		return nil, fmt.Errorf("list parent definition ids: %w", err)
	}
	defer rows.Close()

	items := make([]string, 0)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan parent definition id: %w", err)
		}

		items = append(items, id)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate parent definition ids: %w", err)
	}

	return items, nil
}

func (r *DefinitionRepository) ReplaceDependencies(ctx context.Context, childDefinitionID string, parentDefinitionIDs []string) error {
	const deleteQuery = `
		DELETE FROM job_definition_dependencies
		WHERE job_definition_id = $1
	`

	if _, err := r.db.Exec(ctx, deleteQuery, childDefinitionID); err != nil {
		return fmt.Errorf("delete definition dependencies: %w", err)
	}

	if len(parentDefinitionIDs) == 0 {
		return nil
	}

	const insertQuery = `
		INSERT INTO job_definition_dependencies (
			job_definition_id,
			depends_on_job_definition_id
		) VALUES (
			$1,
			$2
		)
	`

	for _, parentDefinitionID := range parentDefinitionIDs {
		if _, err := r.db.Exec(ctx, insertQuery, childDefinitionID, parentDefinitionID); err != nil {
			return fmt.Errorf("insert definition dependency: %w", err)
		}
	}

	return nil
}

func (r *JobInstanceRepository) CreateDependencies(ctx context.Context, childInstanceID string, parentInstanceIDs []string) error {
	if len(parentInstanceIDs) == 0 {
		return nil
	}

	const query = `
		INSERT INTO job_instance_dependencies (
			job_instance_id,
			depends_on_job_instance_id,
			status
		) VALUES (
			$1,
			$2,
			'pending'
		)
		ON CONFLICT DO NOTHING
	`

	for _, parentInstanceID := range parentInstanceIDs {
		if _, err := r.db.Exec(ctx, query, childInstanceID, parentInstanceID); err != nil {
			return fmt.Errorf("create job instance dependency: %w", err)
		}
	}

	return nil
}

func (r *JobInstanceRepository) MarkDependenciesResolvedByParent(ctx context.Context, parentInstanceID string) error {
	const query = `
		UPDATE job_instance_dependencies
		SET status = 'resolved'
		WHERE depends_on_job_instance_id = $1
		  AND status = 'pending'
	`

	if _, err := r.db.Exec(ctx, query, parentInstanceID); err != nil {
		return fmt.Errorf("mark dependencies resolved by parent: %w", err)
	}

	return nil
}

func (r *JobInstanceRepository) MarkDependenciesBlockedByParent(ctx context.Context, parentInstanceID string) error {
	const query = `
		UPDATE job_instance_dependencies
		SET status = 'blocked'
		WHERE depends_on_job_instance_id = $1
		  AND status <> 'resolved'
	`

	if _, err := r.db.Exec(ctx, query, parentInstanceID); err != nil {
		return fmt.Errorf("mark dependencies blocked by parent: %w", err)
	}

	return nil
}

func (r *JobInstanceRepository) ListDirectChildInstances(ctx context.Context, parentInstanceID string) ([]domain.JobInstance, error) {
	const query = `
		SELECT
			` + jobInstanceSelectColumns + `
		FROM job_instances AS ji
		JOIN job_instance_dependencies AS jid
		  ON jid.job_instance_id = ji.id
		WHERE jid.depends_on_job_instance_id = $1
		ORDER BY ji.created_at ASC
	`

	rows, err := r.db.Query(ctx, query, parentInstanceID)
	if err != nil {
		return nil, fmt.Errorf("list direct child instances: %w", err)
	}
	defer rows.Close()

	items := make([]domain.JobInstance, 0)
	for rows.Next() {
		instance, err := scanJobInstance(rows)
		if err != nil {
			return nil, fmt.Errorf("scan direct child instance: %w", err)
		}

		items = append(items, instance)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate direct child instances: %w", err)
	}

	return items, nil
}

func (r *JobInstanceRepository) HasUnresolvedDependencies(ctx context.Context, jobInstanceID string) (bool, error) {
	const query = `
		SELECT EXISTS (
			SELECT 1
			FROM job_instance_dependencies
			WHERE job_instance_id = $1
			  AND status <> 'resolved'
		)
	`

	var unresolved bool
	if err := r.db.QueryRow(ctx, query, jobInstanceID).Scan(&unresolved); err != nil {
		return false, fmt.Errorf("check unresolved instance dependencies: %w", err)
	}

	return unresolved, nil
}

func (r *JobInstanceRepository) ReleaseBlocked(ctx context.Context, id string, availableAt time.Time) (domain.JobInstance, bool, error) {
	const query = `
		UPDATE job_instances
		SET
			status = 'pending',
			available_at = $2,
			error_message = NULL,
			finished_at = NULL,
			cancelled_at = NULL
		WHERE id = $1
		  AND status = 'blocked'
		RETURNING
			` + jobInstanceSelectColumns + `
	`

	instance, err := scanJobInstance(r.db.QueryRow(ctx, query, id, availableAt))
	if err == nil {
		return instance, true, nil
	}
	if err != pgx.ErrNoRows {
		return domain.JobInstance{}, false, fmt.Errorf("release blocked job instance: %w", err)
	}

	instance, err = r.GetByID(ctx, id)
	if err != nil {
		return domain.JobInstance{}, false, err
	}

	return instance, false, nil
}

func (r *JobInstanceRepository) CancelByDependency(
	ctx context.Context,
	id string,
	result []byte,
	errorMessage string,
	finishedAt time.Time,
) (domain.JobInstance, bool, error) {
	const query = `
		UPDATE job_instances
		SET
			status = 'cancelled',
			result = $2::jsonb,
			error_message = $3,
			finished_at = $4,
			cancelled_at = $4,
			heartbeat_at = NULL
		WHERE id = $1
		  AND status IN ('blocked', 'pending', 'queued', 'waiting_dependency')
		RETURNING
			` + jobInstanceSelectColumns + `
	`

	instance, err := scanJobInstance(r.db.QueryRow(ctx, query, id, result, errorMessage, finishedAt))
	if err == nil {
		return instance, true, nil
	}
	if err != pgx.ErrNoRows {
		return domain.JobInstance{}, false, fmt.Errorf("cancel job instance by dependency: %w", err)
	}

	instance, err = r.GetByID(ctx, id)
	if err != nil {
		return domain.JobInstance{}, false, err
	}

	return instance, false, nil
}

func (r *DefinitionRepository) ListByIDs(ctx context.Context, ids []string) (map[string]domain.JobDefinition, error) {
	if len(ids) == 0 {
		return map[string]domain.JobDefinition{}, nil
	}

	args := make([]any, 0, len(ids))
	placeholders := make([]string, 0, len(ids))
	for idx, id := range ids {
		args = append(args, id)
		placeholders = append(placeholders, fmt.Sprintf("$%d", idx+1))
	}

	query := `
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
		WHERE id IN (` + strings.Join(placeholders, ", ") + `)
	`

	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list job definitions by ids: %w", err)
	}
	defer rows.Close()

	items := make(map[string]domain.JobDefinition, len(ids))
	for rows.Next() {
		definition, err := scanJobDefinition(rows)
		if err != nil {
			return nil, fmt.Errorf("scan job definition by ids: %w", err)
		}

		items[definition.ID] = definition
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate job definitions by ids: %w", err)
	}

	return items, nil
}
