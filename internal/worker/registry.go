package worker

import "github.com/replace-me/go-distributed-jobs/internal/domain"

type Registry struct {
	executors map[domain.JobType]Executor
}

func NewRegistry() *Registry {
	return &Registry{
		executors: make(map[domain.JobType]Executor),
	}
}

func (r *Registry) Register(jobType domain.JobType, executor Executor) {
	r.executors[jobType] = executor
}

func (r *Registry) Get(jobType domain.JobType) (Executor, bool) {
	executor, ok := r.executors[jobType]
	return executor, ok
}
