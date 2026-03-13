package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/replace-me/go-distributed-jobs/internal/config"
	"github.com/replace-me/go-distributed-jobs/internal/domain"
	obsmetrics "github.com/replace-me/go-distributed-jobs/internal/metrics"
	"github.com/replace-me/go-distributed-jobs/internal/queue"
	"github.com/replace-me/go-distributed-jobs/internal/storage/repositories"
)

const recoveryBatchLimit = 100

type Recovery struct {
	pool    *pgxpool.Pool
	cfg     config.Config
	log     *slog.Logger
	leader  *LeaderElector
	metrics *obsmetrics.Metrics
}

func NewRecovery(pool *pgxpool.Pool, cfg config.Config, log *slog.Logger, leader *LeaderElector, metrics *obsmetrics.Metrics) *Recovery {
	return &Recovery{
		pool:    pool,
		cfg:     cfg,
		log:     log,
		leader:  leader,
		metrics: metrics,
	}
}

func (r *Recovery) Run(ctx context.Context) error {
	r.log.Info(
		"scheduler recovery loop started",
		"interval", r.cfg.Scheduler.RecoveryInterval.String(),
		"default_execution_timeout", r.cfg.Scheduler.DefaultExecutionTimeout.String(),
	)

	ticker := time.NewTicker(r.cfg.Scheduler.RecoveryInterval)
	defer ticker.Stop()

	timer := time.NewTimer(0)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			r.log.Info("scheduler recovery loop stopped")
			return nil
		case <-timer.C:
		case <-ticker.C:
		}

		if !r.leader.IsLeader() {
			r.metrics.SetStuckJobsCount(0)
			continue
		}

		if err := r.process(ctx); err != nil {
			if ctx.Err() != nil {
				r.log.Info("scheduler recovery loop stopped")
				return nil
			}

			r.log.Error("process recovery batch", "error", err)
		}
	}
}

func (r *Recovery) process(ctx context.Context) error {
	defaultTimeoutSeconds := int(r.cfg.Scheduler.DefaultExecutionTimeout.Seconds())
	if defaultTimeoutSeconds <= 0 {
		defaultTimeoutSeconds = 1
	}

	instances, err := repositories.NewJobInstanceRepository(r.pool).ListRecoverableRunning(ctx, defaultTimeoutSeconds, recoveryBatchLimit)
	if err != nil {
		return err
	}
	r.metrics.SetStuckJobsCount(len(instances))

	for _, instance := range instances {
		if ctx.Err() != nil || !r.leader.IsLeader() {
			return nil
		}

		if err := r.recoverInstance(ctx, instance.ID); err != nil {
			r.log.Error("recover running job instance", "error", err, "job_instance_id", instance.ID)
		}
	}

	return nil
}

func (r *Recovery) recoverInstance(ctx context.Context, jobInstanceID string) error {
	return repositories.WithTransaction(ctx, r.pool, func(tx pgx.Tx) error {
		definitionsRepo := repositories.NewDefinitionRepository(tx)
		instancesRepo := repositories.NewJobInstanceRepository(tx)
		outboxRepo := repositories.NewOutboxRepository(tx)

		instance, err := instancesRepo.GetByID(ctx, jobInstanceID)
		if err != nil {
			return err
		}

		if instance.Status != domain.JobInstanceStatusRunning {
			return nil
		}

		definition, err := definitionsRepo.GetByID(ctx, instance.JobDefinitionID)
		if err != nil {
			return err
		}

		now := time.Now().UTC()
		if !isExecutionStale(instance, definition, now, r.cfg.Scheduler.DefaultExecutionTimeout) {
			return nil
		}

		if instance.HasCancelRequested() {
			if _, _, err := instancesRepo.CompleteExecution(
				ctx,
				instance.ID,
				domain.JobInstanceStatusCancelled,
				[]byte(`{}`),
				stringPtr("job cancelled while execution was in progress"),
				now,
			); err != nil {
				return err
			}

			r.metrics.RecoveryAction()
			r.metrics.JobsCancelled()
			r.log.Warn("cancelled stale running job instance", "job_instance_id", instance.ID)
			return nil
		}

		if instance.CanRetry() {
			retryAt := now.Add(domain.RetryDelay(definition.RetryBackoffSec, instance.Attempt))
			retryMessage := fmt.Sprintf("execution timeout exceeded after %s", definition.ExecutionTimeout(r.cfg.Scheduler.DefaultExecutionTimeout))

			updated, changed, err := instancesRepo.RequeueAfterFailure(ctx, instance.ID, retryAt, retryMessage)
			if err != nil {
				return err
			}
			if !changed {
				latest, err := instancesRepo.GetByID(ctx, instance.ID)
				if err != nil {
					return err
				}

				if latest.Status == domain.JobInstanceStatusRunning && latest.HasCancelRequested() {
					_, _, err := instancesRepo.CompleteExecution(
						ctx,
						latest.ID,
						domain.JobInstanceStatusCancelled,
						[]byte(`{}`),
						stringPtr("job cancelled while execution was in progress"),
						now,
					)
					return err
				}

				return nil
			}

			payload, err := queue.MarshalJobExecuteMessage(updated, definition)
			if err != nil {
				return fmt.Errorf("marshal recovery retry payload: %w", err)
			}

			metadata, err := json.Marshal(map[string]any{
				"source": "scheduler",
				"reason": "recovery_timeout",
			})
			if err != nil {
				return fmt.Errorf("marshal recovery outbox metadata: %w", err)
			}

			messageKey := updated.ID
			if _, err := outboxRepo.Create(ctx, repositories.CreateOutboxMessageParams{
				AggregateType: domain.OutboxAggregateTypeJobInstance,
				AggregateID:   updated.ID,
				EventType:     domain.OutboxEventTypeJobDispatch,
				Topic:         r.cfg.Kafka.JobsTopic,
				MessageKey:    &messageKey,
				Headers:       []byte(`{}`),
				Payload:       payload,
				Metadata:      metadata,
				Status:        domain.OutboxStatusPending,
				PublishAfter:  retryAt,
			}); err != nil {
				return err
			}

			r.metrics.RecoveryAction()
			r.metrics.JobsRetried()
			r.log.Warn(
				"requeued stale running job instance",
				"job_instance_id", updated.ID,
				"retry_at", retryAt,
				"attempt", updated.Attempt,
			)
			return nil
		}

		message := fmt.Sprintf("execution timeout exceeded after %s", definition.ExecutionTimeout(r.cfg.Scheduler.DefaultExecutionTimeout))
		if _, _, err := instancesRepo.CompleteExecution(
			ctx,
			instance.ID,
			domain.JobInstanceStatusFailed,
			[]byte(`{}`),
			&message,
			now,
		); err != nil {
			return err
		}

		r.metrics.RecoveryAction()
		r.metrics.JobsFailed()
		r.log.Warn("failed stale running job instance", "job_instance_id", instance.ID)

		return nil
	})
}

func isExecutionStale(instance domain.JobInstance, definition domain.JobDefinition, now time.Time, defaultTimeout time.Duration) bool {
	reference := instance.StartedAt
	if instance.HeartbeatAt != nil {
		reference = instance.HeartbeatAt
	}

	if reference == nil {
		return false
	}

	return !reference.Add(definition.ExecutionTimeout(defaultTimeout)).After(now)
}

func stringPtr(value string) *string {
	return &value
}
