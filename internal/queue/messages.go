package queue

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

type JobExecuteMessage struct {
	ExecutionGroupID string    `json:"execution_group_id"`
	EventType        string    `json:"event_type"`
	JobInstanceID    string    `json:"job_instance_id"`
	JobDefinitionID  string    `json:"job_definition_id"`
	JobType          string    `json:"job_type"`
	Attempt          int       `json:"attempt"`
	ScheduledAt      time.Time `json:"scheduled_at"`
	CreatedAt        time.Time `json:"created_at"`
	TriggerSource    string    `json:"trigger_source"`
}

func NewJobExecuteMessage(instance domain.JobInstance, definition domain.JobDefinition) JobExecuteMessage {
	attempt := instance.Attempt + 1
	if attempt < 1 {
		attempt = 1
	}

	return JobExecuteMessage{
		ExecutionGroupID: instance.ExecutionGroupID,
		EventType:        string(domain.OutboxEventTypeJobDispatch),
		JobInstanceID:    instance.ID,
		JobDefinitionID:  definition.ID,
		JobType:          string(definition.JobType),
		Attempt:          attempt,
		ScheduledAt:      instance.ScheduledAt,
		CreatedAt:        instance.CreatedAt,
		TriggerSource:    string(instance.TriggerSource),
	}
}

func MarshalJobExecuteMessage(instance domain.JobInstance, definition domain.JobDefinition) ([]byte, error) {
	return json.Marshal(NewJobExecuteMessage(instance, definition))
}

func DecodeJobExecuteMessage(data []byte) (JobExecuteMessage, error) {
	var message JobExecuteMessage
	if err := json.Unmarshal(data, &message); err != nil {
		return JobExecuteMessage{}, fmt.Errorf("decode job execute message: %w", err)
	}

	if err := message.Validate(); err != nil {
		return JobExecuteMessage{}, err
	}

	return message, nil
}

func (m JobExecuteMessage) Validate() error {
	switch {
	case strings.TrimSpace(m.ExecutionGroupID) == "":
		return fmt.Errorf("execution_group_id is required")
	case strings.TrimSpace(m.EventType) == "":
		return fmt.Errorf("event_type is required")
	case strings.TrimSpace(m.JobInstanceID) == "":
		return fmt.Errorf("job_instance_id is required")
	case strings.TrimSpace(m.JobDefinitionID) == "":
		return fmt.Errorf("job_definition_id is required")
	case strings.TrimSpace(m.JobType) == "":
		return fmt.Errorf("job_type is required")
	case m.Attempt <= 0:
		return fmt.Errorf("attempt must be greater than zero")
	default:
		return nil
	}
}
