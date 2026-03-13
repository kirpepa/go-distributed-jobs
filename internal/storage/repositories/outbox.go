package repositories

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

type OutboxRepository struct {
	db DBTX
}

const outboxSelectColumns = `
	id,
	aggregate_type,
	aggregate_id,
	event_type,
	topic,
	message_key,
	headers,
	payload,
	metadata,
	status,
	attempts,
	publish_after,
	published_at,
	error_message,
	claimed_at,
	claimed_by,
	created_at,
	updated_at
`

type CreateOutboxMessageParams struct {
	AggregateType string
	AggregateID   string
	EventType     domain.OutboxEventType
	Topic         string
	MessageKey    *string
	Headers       []byte
	Payload       []byte
	Metadata      []byte
	Status        domain.OutboxStatus
	PublishAfter  time.Time
}

type ClaimOutboxMessagesParams struct {
	Limit       int
	ClaimedBy   string
	StaleBefore time.Time
}

func NewOutboxRepository(db DBTX) *OutboxRepository {
	return &OutboxRepository{db: db}
}

func (r *OutboxRepository) Create(ctx context.Context, params CreateOutboxMessageParams) (domain.OutboxMessage, error) {
	const query = `
		INSERT INTO outbox (
			aggregate_type,
			aggregate_id,
			event_type,
			topic,
			message_key,
			headers,
			payload,
			metadata,
			status,
			publish_after
		) VALUES (
			$1,
			$2,
			$3,
			$4,
			$5,
			$6::jsonb,
			$7::jsonb,
			$8::jsonb,
			$9,
			$10
		)
		RETURNING
			` + outboxSelectColumns + `
	`

	message, err := scanOutboxMessage(
		r.db.QueryRow(
			ctx,
			query,
			params.AggregateType,
			params.AggregateID,
			string(params.EventType),
			params.Topic,
			nullString(params.MessageKey),
			params.Headers,
			params.Payload,
			params.Metadata,
			string(params.Status),
			params.PublishAfter,
		),
	)
	if err != nil {
		return domain.OutboxMessage{}, fmt.Errorf("create outbox message: %w", err)
	}

	return message, nil
}

func (r *OutboxRepository) ClaimPendingBatch(ctx context.Context, params ClaimOutboxMessagesParams) ([]domain.OutboxMessage, error) {
	const query = `
		WITH candidates AS (
			SELECT id
			FROM outbox
			WHERE publish_after <= NOW()
			  AND (
				status = 'pending'
				OR (status = 'publishing' AND (claimed_at IS NULL OR claimed_at <= $3))
			  )
			ORDER BY publish_after ASC, created_at ASC
			FOR UPDATE SKIP LOCKED
			LIMIT $2
		)
		UPDATE outbox AS o
		SET
			status = 'publishing',
			attempts = o.attempts + 1,
			claimed_at = NOW(),
			claimed_by = $1,
			error_message = NULL
		FROM candidates
		WHERE o.id = candidates.id
		RETURNING
			` + outboxSelectColumns + `
	`

	rows, err := r.db.Query(ctx, query, params.ClaimedBy, params.Limit, params.StaleBefore)
	if err != nil {
		return nil, fmt.Errorf("claim outbox messages: %w", err)
	}
	defer rows.Close()

	messages := make([]domain.OutboxMessage, 0, params.Limit)
	for rows.Next() {
		message, err := scanOutboxMessage(rows)
		if err != nil {
			return nil, fmt.Errorf("scan claimed outbox message: %w", err)
		}

		messages = append(messages, message)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate claimed outbox messages: %w", err)
	}

	return messages, nil
}

func (r *OutboxRepository) MarkPublished(ctx context.Context, id string, publishedAt time.Time) (domain.OutboxMessage, error) {
	const query = `
		UPDATE outbox
		SET
			status = 'published',
			published_at = $2,
			error_message = NULL,
			claimed_at = NULL,
			claimed_by = NULL
		WHERE id = $1
		RETURNING
			` + outboxSelectColumns + `
	`

	message, err := scanOutboxMessage(r.db.QueryRow(ctx, query, id, publishedAt))
	if err != nil {
		return domain.OutboxMessage{}, fmt.Errorf("mark outbox published: %w", err)
	}

	return message, nil
}

func (r *OutboxRepository) MarkFailed(ctx context.Context, id string, errorMessage string) (domain.OutboxMessage, error) {
	const query = `
		UPDATE outbox
		SET
			status = 'failed',
			error_message = $2,
			claimed_at = NULL,
			claimed_by = NULL
		WHERE id = $1
		RETURNING
			` + outboxSelectColumns + `
	`

	message, err := scanOutboxMessage(r.db.QueryRow(ctx, query, id, errorMessage))
	if err != nil {
		return domain.OutboxMessage{}, fmt.Errorf("mark outbox failed: %w", err)
	}

	return message, nil
}

func scanOutboxMessage(row rowScanner) (domain.OutboxMessage, error) {
	var (
		id            pgtype.UUID
		aggregateID   pgtype.UUID
		eventType     string
		messageKey    sql.NullString
		headers       []byte
		payload       []byte
		metadata      []byte
		status        string
		publishedAt   sql.NullTime
		errorMessage  sql.NullString
		claimedAt     sql.NullTime
		claimedBy     sql.NullString
		outboxMessage domain.OutboxMessage
	)

	if err := row.Scan(
		&id,
		&outboxMessage.AggregateType,
		&aggregateID,
		&eventType,
		&outboxMessage.Topic,
		&messageKey,
		&headers,
		&payload,
		&metadata,
		&status,
		&outboxMessage.Attempts,
		&outboxMessage.PublishAfter,
		&publishedAt,
		&errorMessage,
		&claimedAt,
		&claimedBy,
		&outboxMessage.CreatedAt,
		&outboxMessage.UpdatedAt,
	); err != nil {
		return domain.OutboxMessage{}, err
	}

	outboxMessage.ID = scanUUID(id)
	outboxMessage.AggregateID = scanUUID(aggregateID)
	outboxMessage.EventType = domain.OutboxEventType(eventType)
	outboxMessage.MessageKey = nullableString(messageKey)
	outboxMessage.Headers = cloneJSON(headers)
	outboxMessage.Payload = cloneJSON(payload)
	outboxMessage.Metadata = cloneJSON(metadata)
	outboxMessage.Status = domain.OutboxStatus(status)
	outboxMessage.PublishedAt = nullableTime(publishedAt)
	outboxMessage.ErrorMessage = nullableString(errorMessage)
	outboxMessage.ClaimedAt = nullableTime(claimedAt)
	outboxMessage.ClaimedBy = nullableString(claimedBy)

	return outboxMessage, nil
}
