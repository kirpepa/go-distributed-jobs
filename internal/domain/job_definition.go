package domain

import (
	"encoding/json"
	"time"
)

type JobType string

const (
	JobTypeNoop     JobType = "noop"
	JobTypeEcho     JobType = "echo"
	JobTypeHTTPCall JobType = "http_call"
)

type JobDefinition struct {
	ID                 string
	Name               string
	JobType            JobType
	Payload            json.RawMessage
	CronExpression     *string
	MaxRetries         int
	RetryBackoffSec    int
	TimeoutSec         *int
	DedupKeyTemplate   *string
	RateLimitPerMinute *int
	IsActive           bool
	LastScheduledAt    *time.Time
	NextRunAt          *time.Time
	CreatedAt          time.Time
	UpdatedAt          time.Time
}

func (d JobDefinition) ExecutionTimeout(defaultTimeout time.Duration) time.Duration {
	if d.TimeoutSec == nil || *d.TimeoutSec <= 0 {
		return defaultTimeout
	}

	return time.Duration(*d.TimeoutSec) * time.Second
}

func (d JobDefinition) HasDeduplication() bool {
	return d.DedupKeyTemplate != nil && *d.DedupKeyTemplate != ""
}

func (d JobDefinition) HasRateLimit() bool {
	return d.RateLimitPerMinute != nil && *d.RateLimitPerMinute > 0
}
