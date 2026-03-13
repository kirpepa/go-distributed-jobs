package service

import (
	"context"
	"sort"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
	"github.com/replace-me/go-distributed-jobs/internal/storage/repositories"
)

type ExecutionGroupsService struct {
	pool *pgxpool.Pool
}

type ListExecutionGroupsInput struct {
	RootDefinitionID *string
	RootStatus       *domain.JobInstanceStatus
	Limit            int
	Offset           int
}

type ListExecutionGroupsResult struct {
	Items  []ExecutionGroupSummary
	Limit  int
	Offset int
}

type ExecutionGroupSummary struct {
	ExecutionGroupID  string
	RootDefinitionID  string
	RootJobInstanceID string
	RootJobStatus     string
	CreatedAt         time.Time
	ScheduledAt       time.Time
	TotalJobs         int
	TerminalJobs      int
	BlockedJobs       int
	StatusCounts      map[string]int64
}

type ExecutionGroupJobsResult struct {
	ExecutionGroup ExecutionGroupSummary
	Items          []domain.JobInstance
	Limit          int
	Offset         int
}

type ExecutionGroupGraphResult struct {
	ExecutionGroup ExecutionGroupSummary
	Nodes          []domain.JobInstance
	Edges          []domain.JobInstanceDependency
}

func NewExecutionGroupsService(pool *pgxpool.Pool) *ExecutionGroupsService {
	return &ExecutionGroupsService{pool: pool}
}

func (s *ExecutionGroupsService) List(ctx context.Context, input ListExecutionGroupsInput) (ListExecutionGroupsResult, error) {
	repo := repositories.NewJobInstanceRepository(s.pool)

	rows, err := repo.ListExecutionGroups(ctx, repositories.ListExecutionGroupsFilter{
		RootDefinitionID: input.RootDefinitionID,
		RootStatus:       input.RootStatus,
		Limit:            input.Limit,
		Offset:           input.Offset,
	})
	if err != nil {
		return ListExecutionGroupsResult{}, err
	}

	items := make([]ExecutionGroupSummary, 0, len(rows))
	for _, row := range rows {
		summary, err := s.Get(ctx, row.ExecutionGroupID)
		if err != nil {
			return ListExecutionGroupsResult{}, err
		}

		items = append(items, summary)
	}

	return ListExecutionGroupsResult{
		Items:  items,
		Limit:  input.Limit,
		Offset: input.Offset,
	}, nil
}

func (s *ExecutionGroupsService) Get(ctx context.Context, executionGroupID string) (ExecutionGroupSummary, error) {
	jobs, err := repositories.NewJobInstanceRepository(s.pool).ListByExecutionGroup(ctx, executionGroupID)
	if err != nil {
		return ExecutionGroupSummary{}, err
	}
	if len(jobs) == 0 {
		return ExecutionGroupSummary{}, domain.ErrExecutionGroupNotFound
	}

	return summarizeExecutionGroup(jobs), nil
}

func (s *ExecutionGroupsService) ListJobs(ctx context.Context, executionGroupID string, limit, offset int) (ExecutionGroupJobsResult, error) {
	jobs, err := repositories.NewJobInstanceRepository(s.pool).ListByExecutionGroup(ctx, executionGroupID)
	if err != nil {
		return ExecutionGroupJobsResult{}, err
	}
	if len(jobs) == 0 {
		return ExecutionGroupJobsResult{}, domain.ErrExecutionGroupNotFound
	}

	summary := summarizeExecutionGroup(jobs)
	paged := paginateJobs(jobs, limit, offset)

	return ExecutionGroupJobsResult{
		ExecutionGroup: summary,
		Items:          paged,
		Limit:          limit,
		Offset:         offset,
	}, nil
}

func (s *ExecutionGroupsService) Graph(ctx context.Context, executionGroupID string) (ExecutionGroupGraphResult, error) {
	repo := repositories.NewJobInstanceRepository(s.pool)

	jobs, err := repo.ListByExecutionGroup(ctx, executionGroupID)
	if err != nil {
		return ExecutionGroupGraphResult{}, err
	}
	if len(jobs) == 0 {
		return ExecutionGroupGraphResult{}, domain.ErrExecutionGroupNotFound
	}

	edges, err := repo.ListDependenciesByExecutionGroup(ctx, executionGroupID)
	if err != nil {
		return ExecutionGroupGraphResult{}, err
	}

	return ExecutionGroupGraphResult{
		ExecutionGroup: summarizeExecutionGroup(jobs),
		Nodes:          jobs,
		Edges:          edges,
	}, nil
}

func summarizeExecutionGroup(jobs []domain.JobInstance) ExecutionGroupSummary {
	statusCounts := make(map[string]int64)
	terminalJobs := 0
	blockedJobs := 0
	for _, job := range jobs {
		statusCounts[string(job.Status)]++
		if job.Status.IsTerminal() {
			terminalJobs++
		}
		if job.Status == domain.JobInstanceStatusBlocked {
			blockedJobs++
		}
	}

	root := selectExecutionGroupRoot(jobs)

	return ExecutionGroupSummary{
		ExecutionGroupID:  root.ExecutionGroupID,
		RootDefinitionID:  root.JobDefinitionID,
		RootJobInstanceID: root.ID,
		RootJobStatus:     string(root.Status),
		CreatedAt:         jobs[0].CreatedAt,
		ScheduledAt:       root.ScheduledAt,
		TotalJobs:         len(jobs),
		TerminalJobs:      terminalJobs,
		BlockedJobs:       blockedJobs,
		StatusCounts:      statusCounts,
	}
}

func selectExecutionGroupRoot(jobs []domain.JobInstance) domain.JobInstance {
	sorted := make([]domain.JobInstance, len(jobs))
	copy(sorted, jobs)

	sort.SliceStable(sorted, func(i, j int) bool {
		if sorted[i].CreatedAt.Equal(sorted[j].CreatedAt) {
			return sorted[i].ID < sorted[j].ID
		}

		return sorted[i].CreatedAt.Before(sorted[j].CreatedAt)
	})

	for _, job := range sorted {
		if job.TriggerSource != domain.JobTriggerSourceDependency {
			return job
		}
	}

	return sorted[0]
}

func paginateJobs(jobs []domain.JobInstance, limit, offset int) []domain.JobInstance {
	if offset >= len(jobs) {
		return []domain.JobInstance{}
	}

	end := offset + limit
	if end > len(jobs) {
		end = len(jobs)
	}

	items := make([]domain.JobInstance, 0, end-offset)
	items = append(items, jobs[offset:end]...)

	return items
}
