package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"

	"github.com/replace-me/go-distributed-jobs/internal/app"
	"github.com/replace-me/go-distributed-jobs/internal/config"
	obsmetrics "github.com/replace-me/go-distributed-jobs/internal/metrics"
)

func Run(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	deps, err := app.NewDependencies(ctx, cfg, log)
	if err != nil {
		return fmt.Errorf("init dependencies: %w", err)
	}
	defer closeDependencies(log, deps)

	log.Info(
		"scheduler runtime initialized",
		"jobs_topic", cfg.Kafka.JobsTopic,
		"kafka_brokers", cfg.Kafka.Brokers,
	)

	var metrics *obsmetrics.Metrics
	if cfg.Metrics.Enabled {
		metrics = obsmetrics.New(cfg.ServiceName)
		metrics.SetSchedulerLeader(false)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	instanceID := buildRelayID(cfg.ServiceName)
	runtime := NewRuntimeState(cfg, instanceID)

	relay := NewRelay(deps.Postgres, deps.Kafka, cfg, log, metrics)
	leader := NewLeaderElector(deps.Redis, cfg, log, metrics, runtime, instanceID)
	planner := NewPlanner(deps.Postgres, cfg, log, leader, metrics)
	recovery := NewRecovery(deps.Postgres, cfg, log, leader, metrics)

	log.Info("scheduler runtime snapshot", "snapshot", runtime.Snapshot(cfg))

	components := []struct {
		name string
		run  func(context.Context) error
	}{
		{name: "outbox relay", run: relay.Run},
		{name: "leader elector", run: leader.Run},
		{name: "cron planner", run: planner.Run},
		{name: "recovery loop", run: recovery.Run},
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

	log.Info("scheduler runtime stopped")

	return nil
}

func closeDependencies(log *slog.Logger, deps *app.Dependencies) {
	if err := deps.Close(log); err != nil {
		log.Error("close dependencies", "error", err)
	}
}
