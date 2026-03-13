package domain

import (
	"encoding/json"
	"time"
)

type JobInstanceStatus string

const (
	JobInstanceStatusPending           JobInstanceStatus = "pending"
	JobInstanceStatusQueued            JobInstanceStatus = "queued"
	JobInstanceStatusRunning           JobInstanceStatus = "running"
	JobInstanceStatusSucceeded         JobInstanceStatus = "succeeded"
	JobInstanceStatusFailed            JobInstanceStatus = "failed"
	JobInstanceStatusCancelled         JobInstanceStatus = "cancelled"
	JobInstanceStatusBlocked           JobInstanceStatus = "blocked"
	JobInstanceStatusWaitingDependency JobInstanceStatus = "waiting_dependency"
)

func (s JobInstanceStatus) IsValid() bool {
	switch s {
	case JobInstanceStatusPending,
		JobInstanceStatusQueued,
		JobInstanceStatusRunning,
		JobInstanceStatusSucceeded,
		JobInstanceStatusFailed,
		JobInstanceStatusCancelled,
		JobInstanceStatusBlocked,
		JobInstanceStatusWaitingDependency:
		return true
	default:
		return false
	}
}

func (s JobInstanceStatus) IsTerminal() bool {
	switch s {
	case JobInstanceStatusSucceeded,
		JobInstanceStatusFailed,
		JobInstanceStatusCancelled:
		return true
	default:
		return false
	}
}

type JobTriggerSource string

const (
	JobTriggerSourceAPI        JobTriggerSource = "api"
	JobTriggerSourceScheduler  JobTriggerSource = "scheduler"
	JobTriggerSourceDependency JobTriggerSource = "dependency"
	JobTriggerSourceRetry      JobTriggerSource = "retry"
	JobTriggerSourceManual     JobTriggerSource = "manual"
	JobTriggerSourceSystem     JobTriggerSource = "system"
)

type JobInstance struct {
	ID                string
	JobDefinitionID   string
	ExecutionGroupID  string
	Status            JobInstanceStatus
	TriggerSource     JobTriggerSource
	ScheduledAt       time.Time
	AvailableAt       time.Time
	StartedAt         *time.Time
	FinishedAt        *time.Time
	HeartbeatAt       *time.Time
	Attempt           int
	MaxAttempts       int
	Payload           json.RawMessage
	Result            json.RawMessage
	Metadata          json.RawMessage
	ErrorMessage      *string
	CancelRequestedAt *time.Time
	CancelledAt       *time.Time
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

func (j JobInstance) CanStartExecution() bool {
	return j.Status == JobInstanceStatusPending || j.Status == JobInstanceStatusQueued
}

func (j JobInstance) CanCancelBeforeStart() bool {
	switch j.Status {
	case JobInstanceStatusPending,
		JobInstanceStatusQueued,
		JobInstanceStatusBlocked,
		JobInstanceStatusWaitingDependency:
		return true
	default:
		return false
	}
}

func (j JobInstance) HasCancelRequested() bool {
	return j.CancelRequestedAt != nil
}

func (j JobInstance) CanRetry() bool {
	return j.Attempt < j.MaxAttempts
}
