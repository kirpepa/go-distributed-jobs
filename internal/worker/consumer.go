package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/replace-me/go-distributed-jobs/internal/config"
	"github.com/replace-me/go-distributed-jobs/internal/domain"
	obsmetrics "github.com/replace-me/go-distributed-jobs/internal/metrics"
	"github.com/replace-me/go-distributed-jobs/internal/queue"
	"github.com/replace-me/go-distributed-jobs/internal/service"
	"github.com/replace-me/go-distributed-jobs/internal/storage/repositories"
)

type Consumer struct {
	pool         *pgxpool.Pool
	kafka        *kgo.Client
	registry     *Registry
	deduplicator *Deduplicator
	rateLimiter  *RateLimiter
	cfg          config.Config
	log          *slog.Logger
	metrics      *obsmetrics.Metrics
	dag          *service.DAGService
}

func NewConsumer(
	pool *pgxpool.Pool,
	redisClient *redis.Client,
	kafka *kgo.Client,
	registry *Registry,
	cfg config.Config,
	log *slog.Logger,
	metrics *obsmetrics.Metrics,
) *Consumer {
	return &Consumer{
		pool:         pool,
		kafka:        kafka,
		registry:     registry,
		deduplicator: NewDeduplicator(redisClient, cfg),
		rateLimiter:  NewRateLimiter(redisClient),
		cfg:          cfg,
		log:          log,
		metrics:      metrics,
		dag:          service.NewDAGService(pool, cfg.Kafka.JobsTopic, cfg.ServiceName, metrics),
	}
}

func (c *Consumer) Run(ctx context.Context) error {
	c.log.Info(
		"worker consumer started",
		"consumer_group", c.cfg.Worker.ConsumerGroup,
		"poll_timeout", c.cfg.Worker.PollTimeout.String(),
		"jobs_topic", c.cfg.Kafka.JobsTopic,
	)

	for {
		if ctx.Err() != nil {
			c.log.Info("worker consumer stopped")
			return nil
		}

		pollCtx, cancel := context.WithTimeout(ctx, c.cfg.Worker.PollTimeout)
		fetches := c.kafka.PollRecords(pollCtx, 1)
		cancel()

		if ctx.Err() != nil {
			c.log.Info("worker consumer stopped")
			return nil
		}

		if fetches.IsClientClosed() {
			if ctx.Err() != nil {
				c.log.Info("worker consumer stopped")
				return nil
			}

			return errors.New("kafka client closed")
		}

		err0 := fetches.Err0()
		if errors.Is(err0, context.DeadlineExceeded) || errors.Is(err0, context.Canceled) {
			continue
		}

		if err0 != nil {
			return fmt.Errorf("poll kafka records: %w", err0)
		}

		for _, fetchErr := range fetches.Errors() {
			c.log.Error(
				"kafka fetch error",
				"error", fetchErr.Err,
				"topic", fetchErr.Topic,
				"partition", fetchErr.Partition,
			)
		}

		records := fetches.Records()
		if len(records) == 0 {
			continue
		}

		if err := c.processFetchedRecords(ctx, records); err != nil {
			return err
		}
	}
}

func (c *Consumer) processFetchedRecords(ctx context.Context, records []*kgo.Record) error {
	defer c.kafka.AllowRebalance()

	for _, record := range records {
		if err := c.handleRecord(ctx, record); err != nil {
			return err
		}

		commitCtx, cancel := context.WithTimeout(ctx, c.cfg.Worker.PollTimeout)
		err := c.kafka.CommitRecords(commitCtx, record)
		cancel()
		if err != nil {
			return fmt.Errorf("commit kafka record: %w", err)
		}
	}

	return nil
}

func (c *Consumer) handleRecord(ctx context.Context, record *kgo.Record) error {
	message, err := queue.DecodeJobExecuteMessage(record.Value)
	if err != nil {
		c.log.Error(
			"decode job execute message",
			"error", err,
			"topic", record.Topic,
			"partition", record.Partition,
			"offset", record.Offset,
		)
		return nil
	}

	instancesRepo := repositories.NewJobInstanceRepository(c.pool)
	definitionsRepo := repositories.NewDefinitionRepository(c.pool)

	instance, err := instancesRepo.GetByID(ctx, message.JobInstanceID)
	if err != nil {
		if errors.Is(err, domain.ErrJobInstanceNotFound) {
			c.log.Error("job instance not found for kafka message", "job_instance_id", message.JobInstanceID)
			return nil
		}

		return fmt.Errorf("load job instance %s: %w", message.JobInstanceID, err)
	}

	now := time.Now().UTC()

	if instance.Status.IsTerminal() || instance.Status == domain.JobInstanceStatusRunning {
		c.log.Info(
			"skip job execution",
			"job_instance_id", instance.ID,
			"status", instance.Status,
		)
		return nil
	}

	if instance.Status == domain.JobInstanceStatusPending && instance.AvailableAt.After(now) {
		c.log.Info(
			"skip job execution because instance is not yet due",
			"job_instance_id", instance.ID,
			"available_at", instance.AvailableAt,
		)
		return nil
	}

	if !instance.CanStartExecution() {
		c.log.Warn(
			"skip job execution due to unsupported status",
			"job_instance_id", instance.ID,
			"status", instance.Status,
		)
		return nil
	}

	definition, err := definitionsRepo.GetByID(ctx, instance.JobDefinitionID)
	if err != nil {
		if errors.Is(err, domain.ErrJobDefinitionNotFound) {
			return c.finalizeReadyFailure(ctx, instance.ID, "job definition not found")
		}

		return fmt.Errorf("load job definition %s: %w", instance.JobDefinitionID, err)
	}

	dedupDecision, err := c.deduplicator.Check(ctx, definition, instance)
	if err != nil {
		if IsPermanent(err) {
			return c.finalizeReadyFailure(ctx, instance.ID, err.Error())
		}

		return err
	}

	if dedupDecision.Applicable && !dedupDecision.Allowed {
		return c.handleDeduplicated(ctx, instance.ID, dedupDecision)
	}

	rateLimitDecision, err := c.rateLimiter.Check(ctx, definition, instance, now)
	if err != nil {
		return err
	}

	if rateLimitDecision.Applicable && !rateLimitDecision.Allowed {
		c.log.Warn(
			"worker rate limit applied",
			"job_instance_id", instance.ID,
			"job_definition_id", definition.ID,
			"next_available_at", rateLimitDecision.NextAvailable,
		)
		return c.rescheduleBeforeExecution(ctx, instance.ID, definition, rateLimitDecision.NextAvailable, "rate_limit")
	}

	executor, ok := c.registry.Get(definition.JobType)
	if !ok {
		return c.finalizeReadyFailure(ctx, instance.ID, fmt.Sprintf("executor not registered for job type %q", definition.JobType))
	}

	runningInstance, updated, err := instancesRepo.StartExecution(ctx, instance.ID, now)
	if err != nil {
		return err
	}
	if !updated {
		c.log.Info(
			"job instance state changed before execution",
			"job_instance_id", runningInstance.ID,
			"status", runningInstance.Status,
		)
		return nil
	}

	executorName := string(definition.JobType)
	c.log.Info(
		"worker execution started",
		"job_instance_id", runningInstance.ID,
		"job_definition_id", runningInstance.JobDefinitionID,
		"executor", executorName,
		"attempt", runningInstance.Attempt,
		"max_attempts", runningInstance.MaxAttempts,
	)

	executionStartedAt := time.Now()
	result, err := c.executeWithHeartbeat(ctx, runningInstance, definition, executor)
	executionDuration := time.Since(executionStartedAt)
	if err != nil {
		return c.handleExecutionFailure(ctx, runningInstance.ID, definition, executorName, result, err, executionDuration)
	}

	current, err := instancesRepo.GetByID(ctx, runningInstance.ID)
	if err != nil {
		return fmt.Errorf("reload job instance before success finalization: %w", err)
	}

	if current.Status != domain.JobInstanceStatusRunning {
		c.log.Info(
			"skip success finalization because state changed",
			"job_instance_id", current.ID,
			"status", current.Status,
		)
		return nil
	}

	if len(result) == 0 {
		result = json.RawMessage(`{}`)
	}

	var (
		completed        domain.JobInstance
		completedUpdated bool
		releasedChildren []domain.JobInstance
	)

	err = repositories.WithTransaction(ctx, c.pool, func(tx pgx.Tx) error {
		txInstances := repositories.NewJobInstanceRepository(tx)

		latest, err := txInstances.GetByID(ctx, current.ID)
		if err != nil {
			return err
		}
		if latest.Status != domain.JobInstanceStatusRunning {
			completed = latest
			return nil
		}

		completed, completedUpdated, err = txInstances.CompleteExecution(
			ctx,
			latest.ID,
			domain.JobInstanceStatusSucceeded,
			repositories.JSONValue(result),
			nil,
			time.Now().UTC(),
		)
		if err != nil {
			return err
		}
		if !completedUpdated {
			return nil
		}

		releasedChildren, err = c.dag.ReleaseChildrenAfterSuccessTx(ctx, tx, completed)
		return err
	})
	if err != nil {
		return err
	}
	if !completedUpdated {
		c.log.Info(
			"job instance already finalized before success update",
			"job_instance_id", completed.ID,
			"status", completed.Status,
		)
		return nil
	}

	c.log.Info(
		"job instance succeeded",
		"job_instance_id", completed.ID,
		"job_definition_id", completed.JobDefinitionID,
		"execution_group_id", completed.ExecutionGroupID,
		"executor", executorName,
		"attempt", completed.Attempt,
		"released_children", len(releasedChildren),
	)
	c.metrics.JobsSucceeded()
	c.metrics.ObserveJobExecution(executorName, "succeeded", executionDuration)

	return nil
}

func (c *Consumer) finalizeReadyFailure(ctx context.Context, jobInstanceID string, message string) error {
	return c.finalizeReady(ctx, jobInstanceID, domain.JobInstanceStatusFailed, []byte(`{}`), &message)
}

func (c *Consumer) finalizeReady(
	ctx context.Context,
	jobInstanceID string,
	status domain.JobInstanceStatus,
	result []byte,
	errorMessage *string,
) error {
	var (
		updatedInstance domain.JobInstance
		changed         bool
		err             error
	)

	err = repositories.WithTransaction(ctx, c.pool, func(tx pgx.Tx) error {
		instancesRepo := repositories.NewJobInstanceRepository(tx)

		updatedInstance, changed, err = instancesRepo.CompleteReadyInstance(
			ctx,
			jobInstanceID,
			status,
			result,
			errorMessage,
			time.Now().UTC(),
		)
		if err != nil {
			return err
		}
		if !changed {
			return nil
		}
		if status != domain.JobInstanceStatusFailed && status != domain.JobInstanceStatusCancelled {
			return nil
		}

		_, err = c.dag.CancelDescendantsTx(ctx, tx, updatedInstance, status)
		return err
	})
	if err != nil {
		return err
	}
	if !changed {
		c.log.Info(
			"job instance state changed before ready finalization",
			"job_instance_id", updatedInstance.ID,
			"status", updatedInstance.Status,
		)
		return nil
	}

	c.log.Info(
		"job instance finalized before execution",
		"job_instance_id", updatedInstance.ID,
		"status", updatedInstance.Status,
	)
	c.observeTerminalStatus(updatedInstance.Status)

	return nil
}

func (c *Consumer) finalizeFailure(ctx context.Context, jobInstanceID string, message string) error {
	instancesRepo := repositories.NewJobInstanceRepository(c.pool)

	failed, updated, err := instancesRepo.CompleteExecution(
		ctx,
		jobInstanceID,
		domain.JobInstanceStatusFailed,
		[]byte(`{}`),
		&message,
		time.Now().UTC(),
	)
	if err != nil {
		return err
	}
	if !updated {
		c.log.Info(
			"job instance already finalized before failure update",
			"job_instance_id", failed.ID,
			"status", failed.Status,
		)
		return nil
	}

	c.log.Error(
		"job instance failed",
		"job_instance_id", failed.ID,
		"job_definition_id", failed.JobDefinitionID,
		"attempt", failed.Attempt,
		"error", message,
	)
	c.metrics.JobsFailed()

	return nil
}

func (c *Consumer) handleDeduplicated(ctx context.Context, jobInstanceID string, decision DedupDecision) error {
	result, err := json.Marshal(map[string]any{
		"ok":                    true,
		"executor":              "dedup",
		"deduplicated":          true,
		"dedup_key":             decision.Key,
		"owner_job_instance_id": decision.OwnerInstanceID,
	})
	if err != nil {
		return fmt.Errorf("marshal dedup result: %w", err)
	}

	c.log.Info(
		"job instance deduplicated",
		"job_instance_id", jobInstanceID,
		"dedup_key", decision.Key,
		"owner_job_instance_id", decision.OwnerInstanceID,
	)
	c.metrics.JobsDeduplicated()

	return c.finalizeReady(ctx, jobInstanceID, domain.JobInstanceStatusSucceeded, result, nil)
}

func (c *Consumer) rescheduleBeforeExecution(
	ctx context.Context,
	jobInstanceID string,
	definition domain.JobDefinition,
	availableAt time.Time,
	reason string,
) error {
	return repositories.WithTransaction(ctx, c.pool, func(tx pgx.Tx) error {
		instancesRepo := repositories.NewJobInstanceRepository(tx)
		outboxRepo := repositories.NewOutboxRepository(tx)

		updated, changed, err := instancesRepo.RescheduleReadyInstance(ctx, jobInstanceID, availableAt)
		if err != nil {
			return err
		}
		if !changed {
			c.log.Info(
				"job instance state changed before pre-execution reschedule",
				"job_instance_id", updated.ID,
				"status", updated.Status,
			)
			return nil
		}

		if err := c.enqueueDispatchOutbox(ctx, outboxRepo, updated, definition, availableAt, map[string]any{
			"source": "worker",
			"reason": reason,
		}); err != nil {
			return err
		}

		c.log.Warn(
			"job instance rescheduled before execution",
			"job_instance_id", updated.ID,
			"reason", reason,
			"available_at", availableAt,
		)
		if reason == "rate_limit" {
			c.metrics.JobsRateLimited()
		}

		return nil
	})
}

func (c *Consumer) handleExecutionFailure(
	ctx context.Context,
	jobInstanceID string,
	definition domain.JobDefinition,
	executorName string,
	result json.RawMessage,
	execErr error,
	executionDuration time.Duration,
) error {
	return repositories.WithTransaction(ctx, c.pool, func(tx pgx.Tx) error {
		instancesRepo := repositories.NewJobInstanceRepository(tx)
		outboxRepo := repositories.NewOutboxRepository(tx)

		current, err := instancesRepo.GetByID(ctx, jobInstanceID)
		if err != nil {
			return err
		}

		if current.Status != domain.JobInstanceStatusRunning {
			c.log.Info(
				"skip failure handling because state changed",
				"job_instance_id", current.ID,
				"status", current.Status,
			)
			return nil
		}

		if len(result) == 0 {
			result = json.RawMessage(`{}`)
		}

		errorMessage := execErr.Error()
		if current.HasCancelRequested() || !current.CanRetry() || !ShouldRetry(execErr) {
			completed, changed, err := instancesRepo.CompleteExecution(
				ctx,
				current.ID,
				domain.JobInstanceStatusFailed,
				repositories.JSONValue(result),
				&errorMessage,
				time.Now().UTC(),
			)
			if err != nil {
				return err
			}
			if changed {
				if _, err := c.dag.CancelDescendantsTx(ctx, tx, completed, domain.JobInstanceStatusFailed); err != nil {
					return err
				}

				outcome := "retryable_error"
				if IsPermanent(execErr) {
					outcome = "permanent_error"
				}
				if current.HasCancelRequested() {
					outcome = "cancel_requested"
				}
				c.metrics.JobsFailed()
				c.metrics.ObserveJobExecution(executorName, outcome, executionDuration)
				c.log.Error(
					"worker execution finished with terminal failure",
					"job_instance_id", current.ID,
					"job_definition_id", current.JobDefinitionID,
					"executor", executorName,
					"attempt", current.Attempt,
					"retryable", ShouldRetry(execErr),
					"permanent", IsPermanent(execErr),
					"cancel_requested", current.HasCancelRequested(),
					"error", errorMessage,
				)
			}
			return nil
		}

		retryAt := time.Now().UTC().Add(domain.RetryDelay(definition.RetryBackoffSec, current.Attempt))
		retryMessage := fmt.Sprintf("retry scheduled after execution error: %s", errorMessage)

		updated, changed, err := instancesRepo.RequeueAfterFailure(ctx, current.ID, retryAt, retryMessage)
		if err != nil {
			return err
		}
		if !changed {
			latest, err := instancesRepo.GetByID(ctx, current.ID)
			if err != nil {
				return err
			}

			if latest.Status == domain.JobInstanceStatusRunning && latest.HasCancelRequested() {
				_, _, err := instancesRepo.CompleteExecution(
					ctx,
					latest.ID,
					domain.JobInstanceStatusFailed,
					repositories.JSONValue(result),
					&errorMessage,
					time.Now().UTC(),
				)
				return err
			}

			return nil
		}

		if err := c.enqueueDispatchOutbox(ctx, outboxRepo, updated, definition, retryAt, map[string]any{
			"source": "worker",
			"reason": "retry",
		}); err != nil {
			return err
		}

		c.log.Warn(
			"job instance scheduled for retry",
			"job_instance_id", updated.ID,
			"retry_at", retryAt,
			"executor", executorName,
			"attempt", updated.Attempt,
			"max_attempts", updated.MaxAttempts,
			"error", errorMessage,
		)
		c.metrics.JobsRetried()
		c.metrics.ObserveJobExecution(executorName, "retry_scheduled", executionDuration)

		return nil
	})
}

func (c *Consumer) enqueueDispatchOutbox(
	ctx context.Context,
	outboxRepo *repositories.OutboxRepository,
	instance domain.JobInstance,
	definition domain.JobDefinition,
	publishAfter time.Time,
	metadata map[string]any,
) error {
	payload, err := queue.MarshalJobExecuteMessage(instance, definition)
	if err != nil {
		return fmt.Errorf("marshal dispatch payload: %w", err)
	}

	rawMetadata, err := json.Marshal(metadata)
	if err != nil {
		return fmt.Errorf("marshal dispatch metadata: %w", err)
	}

	messageKey := instance.ID
	if _, err := outboxRepo.Create(ctx, repositories.CreateOutboxMessageParams{
		AggregateType: domain.OutboxAggregateTypeJobInstance,
		AggregateID:   instance.ID,
		EventType:     domain.OutboxEventTypeJobDispatch,
		Topic:         c.cfg.Kafka.JobsTopic,
		MessageKey:    &messageKey,
		Headers:       []byte(`{}`),
		Payload:       payload,
		Metadata:      rawMetadata,
		Status:        domain.OutboxStatusPending,
		PublishAfter:  publishAfter,
	}); err != nil {
		return err
	}

	return nil
}

func (c *Consumer) executeWithHeartbeat(
	ctx context.Context,
	instance domain.JobInstance,
	definition domain.JobDefinition,
	executor Executor,
) (json.RawMessage, error) {
	done := make(chan struct{})

	go func() {
		ticker := time.NewTicker(c.cfg.Worker.HeartbeatInterval)
		defer ticker.Stop()

		repository := repositories.NewJobInstanceRepository(c.pool)

		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				heartbeatCtx, cancel := context.WithTimeout(context.Background(), c.cfg.Worker.PollTimeout)
				err := repository.TouchHeartbeat(heartbeatCtx, instance.ID, time.Now().UTC())
				cancel()
				if err != nil {
					c.log.Error("touch job heartbeat", "error", err, "job_instance_id", instance.ID)
				}
			}
		}
	}()

	result, err := executor.Execute(ctx, instance, definition)
	close(done)

	return result, err
}

func (c *Consumer) observeTerminalStatus(status domain.JobInstanceStatus) {
	switch status {
	case domain.JobInstanceStatusSucceeded:
		c.metrics.JobsSucceeded()
	case domain.JobInstanceStatusFailed:
		c.metrics.JobsFailed()
	case domain.JobInstanceStatusCancelled:
		c.metrics.JobsCancelled()
	}
}
