package worker

import (
	"context"
	"encoding/json"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

type Executor interface {
	Execute(ctx context.Context, instance domain.JobInstance, definition domain.JobDefinition) (json.RawMessage, error)
}

type NoopExecutor struct{}

func (NoopExecutor) Execute(_ context.Context, _ domain.JobInstance, _ domain.JobDefinition) (json.RawMessage, error) {
	return json.RawMessage(`{"ok":true,"executor":"noop"}`), nil
}
