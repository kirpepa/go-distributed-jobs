package domain

import (
	"encoding/json"
	"time"
)

type OutboxStatus string

const OutboxAggregateTypeJobInstance = "job_instance"

const (
	OutboxStatusPending    OutboxStatus = "pending"
	OutboxStatusPublishing OutboxStatus = "publishing"
	OutboxStatusPublished  OutboxStatus = "published"
	OutboxStatusFailed     OutboxStatus = "failed"
)

func (s OutboxStatus) IsValid() bool {
	switch s {
	case OutboxStatusPending,
		OutboxStatusPublishing,
		OutboxStatusPublished,
		OutboxStatusFailed:
		return true
	default:
		return false
	}
}

type OutboxEventType string

const (
	OutboxEventTypeJobInstanceCreated OutboxEventType = "job.instance.created"
	OutboxEventTypeJobDispatch        OutboxEventType = "job.instance.dispatch"
)

type OutboxMessage struct {
	ID            string
	AggregateType string
	AggregateID   string
	EventType     OutboxEventType
	Topic         string
	MessageKey    *string
	Headers       json.RawMessage
	Payload       json.RawMessage
	Metadata      json.RawMessage
	Status        OutboxStatus
	Attempts      int
	PublishAfter  time.Time
	PublishedAt   *time.Time
	ErrorMessage  *string
	ClaimedAt     *time.Time
	ClaimedBy     *string
	CreatedAt     time.Time
	UpdatedAt     time.Time
}
