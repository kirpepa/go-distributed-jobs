package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/replace-me/go-distributed-jobs/internal/config"
	"github.com/replace-me/go-distributed-jobs/internal/queue"
	"github.com/replace-me/go-distributed-jobs/internal/storage"
)

const dependencyCheckTimeout = 3 * time.Second

type Dependencies struct {
	Postgres *pgxpool.Pool
	Redis    *redis.Client
	Kafka    *kgo.Client
}

type ReadinessReport struct {
	Ready  bool                       `json:"ready"`
	Checks map[string]DependencyCheck `json:"checks"`
}

type DependencyCheck struct {
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

func NewDependencies(ctx context.Context, cfg config.Config, log *slog.Logger, kafkaOpts ...kgo.Opt) (*Dependencies, error) {
	deps := &Dependencies{}

	postgresPool, err := storage.NewPostgresPool(ctx, cfg, log)
	if err != nil {
		return nil, fmt.Errorf("init postgres: %w", err)
	}
	deps.Postgres = postgresPool

	redisClient, err := storage.NewRedisClient(ctx, cfg, log)
	if err != nil {
		_ = deps.Close(log)
		return nil, fmt.Errorf("init redis: %w", err)
	}
	deps.Redis = redisClient

	kafkaClient, err := queue.NewKafkaClient(ctx, cfg, log, kafkaOpts...)
	if err != nil {
		_ = deps.Close(log)
		return nil, fmt.Errorf("init kafka: %w", err)
	}
	deps.Kafka = kafkaClient

	log.Info("dependencies initialized")

	return deps, nil
}

func (d *Dependencies) Close(log *slog.Logger) error {
	if d == nil {
		return nil
	}

	var errs []error

	if d.Kafka != nil {
		log.Info("closing kafka client")
		d.Kafka.Close()
	}

	if d.Redis != nil {
		log.Info("closing redis client")
		if err := d.Redis.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close redis client: %w", err))
		}
	}

	if d.Postgres != nil {
		log.Info("closing postgres pool")
		d.Postgres.Close()
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}

	return nil
}

func (d *Dependencies) Readiness(ctx context.Context) ReadinessReport {
	report := ReadinessReport{
		Ready: true,
		Checks: map[string]DependencyCheck{
			"postgres": {Status: "unknown"},
			"redis":    {Status: "unknown"},
			"kafka":    {Status: "unknown"},
		},
	}

	type result struct {
		name string
		err  error
	}

	checkCtx, cancel := context.WithTimeout(ctx, dependencyCheckTimeout)
	defer cancel()

	results := make(chan result, 3)

	go func() {
		results <- result{name: "postgres", err: storage.PingPostgres(checkCtx, d.Postgres)}
	}()

	go func() {
		results <- result{name: "redis", err: storage.PingRedis(checkCtx, d.Redis)}
	}()

	go func() {
		results <- result{name: "kafka", err: queue.PingKafka(checkCtx, d.Kafka)}
	}()

	for range 3 {
		res := <-results

		if res.err != nil {
			report.Ready = false
			report.Checks[res.name] = DependencyCheck{
				Status: "down",
				Error:  res.err.Error(),
			}
			continue
		}

		report.Checks[res.name] = DependencyCheck{Status: "up"}
	}

	return report
}
