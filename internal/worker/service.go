package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"

	"github.com/replace-me/go-distributed-jobs/internal/app"
	"github.com/replace-me/go-distributed-jobs/internal/config"
	"github.com/replace-me/go-distributed-jobs/internal/domain"
	obsmetrics "github.com/replace-me/go-distributed-jobs/internal/metrics"
	"github.com/replace-me/go-distributed-jobs/internal/queue"
)

func Run(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	deps, err := app.NewDependencies(ctx, cfg, log, queue.WorkerConsumerOptions(cfg)...)
	if err != nil {
		return fmt.Errorf("init dependencies: %w", err)
	}
	defer closeDependencies(log, deps)

	log.Info(
		"worker runtime initialized",
		"jobs_topic", cfg.Kafka.JobsTopic,
		"kafka_brokers", cfg.Kafka.Brokers,
		"consumer_group", cfg.Worker.ConsumerGroup,
	)

	var metrics *obsmetrics.Metrics
	if cfg.Metrics.Enabled {
		metrics = obsmetrics.New(cfg.ServiceName)
	}

	registry := NewRegistry()
	registry.Register(domain.JobTypeNoop, NoopExecutor{})
	registry.Register(domain.JobTypeEcho, EchoExecutor{})
	registry.Register(domain.JobTypeHTTPCall, NewHTTPCallExecutor(cfg, log))

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	consumer := NewConsumer(deps.Postgres, deps.Redis, deps.Kafka, registry, cfg, log, metrics)
	components := []struct {
		name string
		run  func(context.Context) error
	}{
		{name: "worker consumer", run: consumer.Run},
	}

	if cfg.Metrics.Enabled {
		mux := http.NewServeMux()
		mux.Handle("/metrics", metrics.Handler())
		components = append(components, struct {
			name string
			run  func(context.Context) error
		}{
			name: "metrics server",
			run: func(ctx context.Context) error {
				return obsmetrics.RunServer(ctx, cfg.Metrics.Addr, log, mux)
			},
		})
	}

	var (
		wg        sync.WaitGroup
		firstErr  error
		firstErrM sync.Mutex
	)

	for _, component := range components {
		component := component
		wg.Add(1)

		go func() {
			defer wg.Done()

			if err := component.run(runCtx); err != nil && !errors.Is(err, context.Canceled) {
				firstErrM.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("%s: %w", component.name, err)
					cancel()
				}
				firstErrM.Unlock()
			}
		}()
	}

	<-runCtx.Done()
	wg.Wait()

	if firstErr != nil {
		return firstErr
	}

	log.Info("worker runtime stopped")

	return nil
}

func closeDependencies(log *slog.Logger, deps *app.Dependencies) {
	if err := deps.Close(log); err != nil {
		log.Error("close dependencies", "error", err)
	}
}
