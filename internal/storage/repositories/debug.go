package repositories

import (
	"context"
	"fmt"
	"strings"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

type ListOutboxFilter struct {
	Status      *string
	Topic       *string
	EventType   *string
	AggregateID *string
	Limit       int
	Offset      int
}

func (r *OutboxRepository) List(ctx context.Context, filter ListOutboxFilter) ([]domain.OutboxMessage, error) {
	query := `
		SELECT
			` + outboxSelectColumns + `
		FROM outbox
	`

	args := make([]any, 0, 6)
	conditions := make([]string, 0, 4)

	if filter.Status != nil {
		args = append(args, *filter.Status)
		conditions = append(conditions, fmt.Sprintf("status = $%d", len(args)))
	}
	if filter.Topic != nil {
		args = append(args, *filter.Topic)
		conditions = append(conditions, fmt.Sprintf("topic = $%d", len(args)))
	}
	if filter.EventType != nil {
		args = append(args, *filter.EventType)
		conditions = append(conditions, fmt.Sprintf("event_type = $%d", len(args)))
	}
	if filter.AggregateID != nil {
		args = append(args, *filter.AggregateID)
		conditions = append(conditions, fmt.Sprintf("aggregate_id = $%d", len(args)))
	}

	var builder strings.Builder
	builder.WriteString(query)
	if len(conditions) > 0 {
		builder.WriteString(" WHERE ")
		builder.WriteString(strings.Join(conditions, " AND "))
	}

	args = append(args, filter.Limit, filter.Offset)
	builder.WriteString(fmt.Sprintf(" ORDER BY created_at DESC LIMIT $%d OFFSET $%d", len(args)-1, len(args)))

	rows, err := r.db.Query(ctx, builder.String(), args...)
	if err != nil {
		return nil, fmt.Errorf("list outbox messages: %w", err)
	}
	defer rows.Close()

	items := make([]domain.OutboxMessage, 0, filter.Limit)
	for rows.Next() {
		message, err := scanOutboxMessage(rows)
		if err != nil {
			return nil, fmt.Errorf("scan outbox message: %w", err)
		}

		items = append(items, message)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox messages: %w", err)
	}

	return items, nil
}

func (r *OutboxRepository) CountByStatus(ctx context.Context) (map[string]int64, error) {
	const query = `
		SELECT status, COUNT(*)
		FROM outbox
		GROUP BY status
	`

	rows, err := r.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("count outbox by status: %w", err)
	}
	defer rows.Close()

	counts := make(map[string]int64)
	for rows.Next() {
		var (
			status string
			count  int64
		)

		if err := rows.Scan(&status, &count); err != nil {
			return nil, fmt.Errorf("scan outbox status count: %w", err)
		}

		counts[status] = count
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox status counts: %w", err)
	}

	return counts, nil
}

func (r *OutboxRepository) CountPending(ctx context.Context) (int, error) {
	const query = `
		SELECT COUNT(*)
		FROM outbox
		WHERE status = 'pending'
	`

	var count int
	if err := r.db.QueryRow(ctx, query).Scan(&count); err != nil {
		return 0, fmt.Errorf("count pending outbox messages: %w", err)
	}

	return count, nil
}

func (r *JobInstanceRepository) CountByStatus(ctx context.Context) (map[string]int64, error) {
	const query = `
		SELECT status, COUNT(*)
		FROM job_instances
		GROUP BY status
	`

	rows, err := r.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("count job instances by status: %w", err)
	}
	defer rows.Close()

	counts := make(map[string]int64)
	for rows.Next() {
		var (
			status string
			count  int64
		)

		if err := rows.Scan(&status, &count); err != nil {
			return nil, fmt.Errorf("scan job status count: %w", err)
		}

		counts[status] = count
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate job status counts: %w", err)
	}

	return counts, nil
}

func (r *JobInstanceRepository) CountRecoverableRunning(ctx context.Context, defaultTimeoutSeconds int) (int, error) {
	const query = `
		SELECT COUNT(*)
		FROM job_instances AS ji
		JOIN job_definitions AS jd
		  ON jd.id = ji.job_definition_id
		WHERE ji.status = 'running'
		  AND COALESCE(ji.heartbeat_at, ji.started_at) IS NOT NULL
		  AND COALESCE(ji.heartbeat_at, ji.started_at) <= NOW() - make_interval(secs => GREATEST(COALESCE(jd.timeout_seconds, $1), 1))
	`

	var count int
	if err := r.db.QueryRow(ctx, query, defaultTimeoutSeconds).Scan(&count); err != nil {
		return 0, fmt.Errorf("count recoverable running job instances: %w", err)
	}

	return count, nil
}
