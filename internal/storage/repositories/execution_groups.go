package repositories

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

type ListExecutionGroupsFilter struct {
	RootDefinitionID *string
	RootStatus       *domain.JobInstanceStatus
	Limit            int
	Offset           int
}

type ExecutionGroupRow struct {
	ExecutionGroupID string
	CreatedAt        time.Time
	ScheduledAt      time.Time
	TotalJobs        int
}

func (r *JobInstanceRepository) ListExecutionGroups(ctx context.Context, filter ListExecutionGroupsFilter) ([]ExecutionGroupRow, error) {
	query := `
		SELECT
			execution_group_id,
			MIN(created_at) AS created_at,
			MIN(scheduled_at) AS scheduled_at,
			COUNT(*) AS total_jobs
		FROM job_instances
	`

	args := make([]any, 0, 4)
	conditions := make([]string, 0, 2)

	if filter.RootDefinitionID != nil {
		args = append(args, *filter.RootDefinitionID)
		conditions = append(conditions, fmt.Sprintf(`EXISTS (
			SELECT 1
			FROM job_instances AS roots
			WHERE roots.execution_group_id = job_instances.execution_group_id
			  AND roots.trigger_source <> 'dependency'
			  AND roots.job_definition_id = $%d
		)`, len(args)))
	}

	if filter.RootStatus != nil {
		args = append(args, string(*filter.RootStatus))
		conditions = append(conditions, fmt.Sprintf(`EXISTS (
			SELECT 1
			FROM job_instances AS roots
			WHERE roots.execution_group_id = job_instances.execution_group_id
			  AND roots.trigger_source <> 'dependency'
			  AND roots.status = $%d
		)`, len(args)))
	}

	if len(conditions) > 0 {
		query += " WHERE " + strings.Join(conditions, " AND ")
	}

	args = append(args, filter.Limit, filter.Offset)
	query += fmt.Sprintf(`
		GROUP BY execution_group_id
		ORDER BY MIN(created_at) DESC
		LIMIT $%d OFFSET $%d
	`, len(args)-1, len(args))

	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list execution groups: %w", err)
	}
	defer rows.Close()

	items := make([]ExecutionGroupRow, 0, filter.Limit)
	for rows.Next() {
		var item ExecutionGroupRow
		if err := rows.Scan(&item.ExecutionGroupID, &item.CreatedAt, &item.ScheduledAt, &item.TotalJobs); err != nil {
			return nil, fmt.Errorf("scan execution group: %w", err)
		}

		items = append(items, item)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate execution groups: %w", err)
	}

	return items, nil
}

func (r *JobInstanceRepository) CountExecutionGroups(ctx context.Context) (int64, error) {
	const query = `
		SELECT COUNT(*)
		FROM (
			SELECT execution_group_id
			FROM job_instances
			GROUP BY execution_group_id
		) AS groups
	`

	var count int64
	if err := r.db.QueryRow(ctx, query).Scan(&count); err != nil {
		return 0, fmt.Errorf("count execution groups: %w", err)
	}

	return count, nil
}

func (r *JobInstanceRepository) ListByExecutionGroup(ctx context.Context, executionGroupID string) ([]domain.JobInstance, error) {
	const query = `
		SELECT
			` + jobInstanceSelectColumns + `
		FROM job_instances
		WHERE execution_group_id = $1
		ORDER BY created_at ASC
	`

	rows, err := r.db.Query(ctx, query, executionGroupID)
	if err != nil {
		return nil, fmt.Errorf("list job instances by execution group: %w", err)
	}
	defer rows.Close()

	items := make([]domain.JobInstance, 0)
	for rows.Next() {
		instance, err := scanJobInstance(rows)
		if err != nil {
			return nil, fmt.Errorf("scan job instance by execution group: %w", err)
		}

		items = append(items, instance)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate job instances by execution group: %w", err)
	}

	return items, nil
}

func (r *JobInstanceRepository) ListDependenciesByExecutionGroup(ctx context.Context, executionGroupID string) ([]domain.JobInstanceDependency, error) {
	const query = `
		SELECT
			jid.job_instance_id,
			jid.depends_on_job_instance_id,
			jid.status,
			jid.created_at
		FROM job_instance_dependencies AS jid
		JOIN job_instances AS ji
		  ON ji.id = jid.job_instance_id
		WHERE ji.execution_group_id = $1
		ORDER BY jid.created_at ASC
	`

	rows, err := r.db.Query(ctx, query, executionGroupID)
	if err != nil {
		return nil, fmt.Errorf("list job instance dependencies by execution group: %w", err)
	}
	defer rows.Close()

	items := make([]domain.JobInstanceDependency, 0)
	for rows.Next() {
		var item domain.JobInstanceDependency
		if err := rows.Scan(&item.JobInstanceID, &item.DependsOnJobInstanceID, &item.Status, &item.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan job instance dependency by execution group: %w", err)
		}

		items = append(items, item)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate job instance dependencies by execution group: %w", err)
	}

	return items, nil
}
