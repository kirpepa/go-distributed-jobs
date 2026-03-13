package service

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
	obsmetrics "github.com/replace-me/go-distributed-jobs/internal/metrics"
	"github.com/replace-me/go-distributed-jobs/internal/storage/repositories"
)

type JobsService struct {
	pool        *pgxpool.Pool
	jobsTopic   string
	serviceName string
	metrics     *obsmetrics.Metrics
	dag         *DAGService
}

type CreateManualJobInput struct {
	JobDefinitionID string
	PayloadOverride json.RawMessage
}

type ListJobsInput struct {
	Status           *domain.JobInstanceStatus
	DefinitionID     *string
	ExecutionGroupID *string
	Limit            int
	Offset           int
}

type ListJobsResult struct {
	Items  []domain.JobInstance
	Limit  int
	Offset int
}

func NewJobsService(pool *pgxpool.Pool, jobsTopic, serviceName string, metrics *obsmetrics.Metrics) *JobsService {
	return &JobsService{
		pool:        pool,
		jobsTopic:   jobsTopic,
		serviceName: serviceName,
		metrics:     metrics,
		dag:         NewDAGService(pool, jobsTopic, serviceName, metrics),
	}
}

func (s *JobsService) CreateManual(ctx context.Context, input CreateManualJobInput) (domain.JobInstance, error) {
	result, err := s.dag.CreateManual(ctx, input.JobDefinitionID, input.PayloadOverride)
	if err != nil {
		return domain.JobInstance{}, err
	}

	return result.RootInstance, nil
}

func (s *JobsService) Cancel(ctx context.Context, id string) (domain.JobInstance, error) {
	var cancelled domain.JobInstance
	var incrementCancelled bool

	err := repositories.WithTransaction(ctx, s.pool, func(tx pgx.Tx) error {
		instancesRepo := repositories.NewJobInstanceRepository(tx)

		current, err := instancesRepo.GetByID(ctx, id)
		if err != nil {
			return err
		}

		if current.Status.IsTerminal() {
			cancelled = current
			return nil
		}

		now := time.Now().UTC()

		switch {
		case current.CanCancelBeforeStart():
			updated, changed, err := instancesRepo.CancelBeforeStart(ctx, current.ID, now)
			if err != nil {
				return err
			}
			if changed {
				if _, err := s.dag.CancelDescendantsTx(ctx, tx, updated, domain.JobInstanceStatusCancelled); err != nil {
					return err
				}
			}

			cancelled = updated
			incrementCancelled = changed
			return nil
		case current.Status == domain.JobInstanceStatusRunning:
			updated, _, err := instancesRepo.RequestCancelRunning(ctx, current.ID, now)
			if err != nil {
				return err
			}

			cancelled = updated
			return nil
		default:
			cancelled = current
			return nil
		}
	})
	if err != nil {
		return domain.JobInstance{}, err
	}

	if incrementCancelled {
		s.metrics.JobsCancelled()
	}

	return cancelled, nil
}

func (s *JobsService) GetByID(ctx context.Context, id string) (domain.JobInstance, error) {
	return repositories.NewJobInstanceRepository(s.pool).GetByID(ctx, id)
}

func (s *JobsService) List(ctx context.Context, input ListJobsInput) (ListJobsResult, error) {
	items, err := repositories.NewJobInstanceRepository(s.pool).List(ctx, repositories.ListJobInstancesFilter{
		Status:           input.Status,
		DefinitionID:     input.DefinitionID,
		ExecutionGroupID: input.ExecutionGroupID,
		Limit:            input.Limit,
		Offset:           input.Offset,
	})
	if err != nil {
		return ListJobsResult{}, err
	}

	return ListJobsResult{
		Items:  items,
		Limit:  input.Limit,
		Offset: input.Offset,
	}, nil
}
func cloneRawJSON(src json.RawMessage) json.RawMessage {
	if len(src) == 0 {
		return json.RawMessage(`{}`)
	}

	dst := make([]byte, len(src))
	copy(dst, src)

	return json.RawMessage(dst)
}
