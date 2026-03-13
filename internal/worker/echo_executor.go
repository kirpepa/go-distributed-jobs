package worker

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

type EchoExecutor struct{}

func (EchoExecutor) Execute(_ context.Context, instance domain.JobInstance, _ domain.JobDefinition) (json.RawMessage, error) {
	var payload any
	if len(instance.Payload) > 0 {
		if err := json.Unmarshal(instance.Payload, &payload); err != nil {
			return nil, Permanent(fmt.Errorf("decode echo payload: %w", err))
		}
	}

	result, err := json.Marshal(map[string]any{
		"ok":       true,
		"executor": "echo",
		"echo":     payload,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal echo result: %w", err)
	}

	return result, nil
}
