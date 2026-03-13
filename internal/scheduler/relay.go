package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/replace-me/go-distributed-jobs/internal/config"
	"github.com/replace-me/go-distributed-jobs/internal/domain"
	obsmetrics "github.com/replace-me/go-distributed-jobs/internal/metrics"
	"github.com/replace-me/go-distributed-jobs/internal/storage/repositories"
)

type Relay struct {
	pool    *pgxpool.Pool
	kafka   *kgo.Client
	cfg     config.Config
	log     *slog.Logger
	metrics *obsmetrics.Metrics
	relayID string
}

func NewRelay(pool *pgxpool.Pool, kafka *kgo.Client, cfg config.Config, log *slog.Logger, metrics *obsmetrics.Metrics) *Relay {
	return &Relay{
		pool:    pool,
		kafka:   kafka,
		cfg:     cfg,
		log:     log,
		metrics: metrics,
		relayID: buildRelayID(cfg.ServiceName),
	}
}

func (r *Relay) Run(ctx context.Context) error {
	r.log.Info(
		"outbox relay started",
		"relay_id", r.relayID,
		"poll_interval", r.cfg.Outbox.PollInterval.String(),
		"batch_size", r.cfg.Outbox.BatchSize,
		"claim_timeout", r.cfg.Outbox.ClaimTimeout.String(),
		"jobs_topic", r.cfg.Kafka.JobsTopic,
	)

	timer := time.NewTimer(0)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			r.log.Info("outbox relay stopped")
			return nil
		case <-timer.C:
		}

		processed, err := r.processBatch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				r.log.Info("outbox relay stopped")
				return nil
			}

			r.log.Error("process outbox batch", "error", err)
		}

		nextDelay := r.cfg.Outbox.PollInterval
		if processed >= r.cfg.Outbox.BatchSize {
			nextDelay = 0
		}

		timer.Reset(nextDelay)
	}
}

func (r *Relay) processBatch(ctx context.Context) (int, error) {
	outboxRepo := repositories.NewOutboxRepository(r.pool)
	r.updatePendingCount(ctx, outboxRepo)

	messages, err := outboxRepo.ClaimPendingBatch(ctx, repositories.ClaimOutboxMessagesParams{
		Limit:       r.cfg.Outbox.BatchSize,
		ClaimedBy:   r.relayID,
		StaleBefore: time.Now().UTC().Add(-r.cfg.Outbox.ClaimTimeout),
	})
	if err != nil {
		return 0, err
	}

	if len(messages) == 0 {
		return 0, nil
	}

	for _, message := range messages {
		if ctx.Err() != nil {
			return len(messages), nil
		}

		published, err := r.processMessage(ctx, message)
		if err == nil {
			continue
		}

		r.log.Error(
			"relay process message failed",
			"error", err,
			"outbox_id", message.ID,
			"job_instance_id", message.AggregateID,
			"published_to_kafka", published,
		)

		if published || ctx.Err() != nil || errors.Is(err, context.Canceled) {
			continue
		}

		if _, markErr := outboxRepo.MarkFailed(ctx, message.ID, err.Error()); markErr != nil {
			r.log.Error(
				"mark outbox failed",
				"error", markErr,
				"outbox_id", message.ID,
				"job_instance_id", message.AggregateID,
			)
		}
	}

	r.updatePendingCount(ctx, outboxRepo)

	return len(messages), nil
}

func (r *Relay) processMessage(ctx context.Context, message domain.OutboxMessage) (bool, error) {
	startedAt := time.Now()
	instancesRepo := repositories.NewJobInstanceRepository(r.pool)

	instance, err := instancesRepo.GetByID(ctx, message.AggregateID)
	if err != nil {
		return false, fmt.Errorf("load job instance: %w", err)
	}

	if instance.Status != domain.JobInstanceStatusPending {
		if _, err := repositories.NewOutboxRepository(r.pool).MarkPublished(ctx, message.ID, time.Now().UTC()); err != nil {
			return false, fmt.Errorf("mark already-processed outbox published: %w", err)
		}

		r.log.Info(
			"outbox message finalized without publish",
			"outbox_id", message.ID,
			"job_instance_id", instance.ID,
			"job_status", instance.Status,
		)

		return false, nil
	}

	record := &kgo.Record{
		Topic: message.Topic,
		Value: message.Payload,
	}
	if message.MessageKey != nil {
		record.Key = []byte(*message.MessageKey)
	}

	if err := r.kafka.ProduceSync(ctx, record).FirstErr(); err != nil {
		r.metrics.OutboxPublishFailed(time.Since(startedAt))
		return false, fmt.Errorf("publish kafka message: %w", err)
	}

	if err := repositories.WithTransaction(ctx, r.pool, func(tx pgx.Tx) error {
		txInstances := repositories.NewJobInstanceRepository(tx)
		txOutbox := repositories.NewOutboxRepository(tx)

		current, err := txInstances.GetByID(ctx, instance.ID)
		if err != nil {
			return err
		}

		if current.Status == domain.JobInstanceStatusPending {
			if _, _, err := txInstances.MarkQueued(ctx, current.ID); err != nil {
				return err
			}
		}

		if _, err := txOutbox.MarkPublished(ctx, message.ID, time.Now().UTC()); err != nil {
			return err
		}

		return nil
	}); err != nil {
		return true, fmt.Errorf("finalize published outbox: %w", err)
	}

	r.log.Info(
		"outbox message published",
		"outbox_id", message.ID,
		"job_instance_id", instance.ID,
		"topic", message.Topic,
	)
	r.metrics.OutboxPublished(time.Since(startedAt))

	return true, nil
}

func (r *Relay) updatePendingCount(ctx context.Context, repo *repositories.OutboxRepository) {
	count, err := repo.CountPending(ctx)
	if err != nil {
		r.log.Debug("count pending outbox messages failed", "error", err)
		return
	}

	r.metrics.SetOutboxPendingCount(count)
}

func buildRelayID(serviceName string) string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown-host"
	}

	return fmt.Sprintf("%s-%s-%d", serviceName, host, os.Getpid())
}
