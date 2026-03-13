package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/replace-me/go-distributed-jobs/internal/config"
	obsmetrics "github.com/replace-me/go-distributed-jobs/internal/metrics"
)

var (
	leaderRenewScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
`)
	leaderReleaseScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0
`)
)

type LeaderElector struct {
	redis      *redis.Client
	cfg        config.Config
	log        *slog.Logger
	metrics    *obsmetrics.Metrics
	runtime    *RuntimeState
	instanceID string
	leader     atomic.Bool
}

func NewLeaderElector(
	redisClient *redis.Client,
	cfg config.Config,
	log *slog.Logger,
	metrics *obsmetrics.Metrics,
	runtime *RuntimeState,
	instanceID string,
) *LeaderElector {
	return &LeaderElector{
		redis:      redisClient,
		cfg:        cfg,
		log:        log,
		metrics:    metrics,
		runtime:    runtime,
		instanceID: instanceID,
	}
}

func (e *LeaderElector) Run(ctx context.Context) error {
	e.log.Info(
		"scheduler leader elector started",
		"lock_key", e.cfg.Scheduler.LeaderLockKey,
		"leader_ttl", e.cfg.Scheduler.LeaderTTL.String(),
		"renew_interval", e.cfg.Scheduler.LeaderRenewInterval.String(),
		"instance_id", e.instanceID,
	)

	ticker := time.NewTicker(e.cfg.Scheduler.LeaderRenewInterval)
	defer ticker.Stop()

	if err := e.step(ctx); err != nil && ctx.Err() == nil {
		e.log.Error("leader election step failed", "error", err)
	}

	for {
		select {
		case <-ctx.Done():
			e.releaseOnShutdown()
			e.log.Info("scheduler leader elector stopped")
			return nil
		case <-ticker.C:
			if err := e.step(ctx); err != nil {
				if ctx.Err() != nil {
					e.releaseOnShutdown()
					e.log.Info("scheduler leader elector stopped")
					return nil
				}

				e.log.Error("leader election step failed", "error", err)
			}
		}
	}
}

func (e *LeaderElector) IsLeader() bool {
	return e.leader.Load()
}

func (e *LeaderElector) step(ctx context.Context) error {
	if e.IsLeader() {
		renewed, err := e.renew(ctx)
		if err != nil {
			if e.leader.Swap(false) {
				e.runtime.MarkLeaderLost(time.Now().UTC())
				e.metrics.SetSchedulerLeader(false)
				e.log.Warn("scheduler leadership lost", "snapshot", e.runtime.Snapshot(e.cfg))
			}

			return err
		}

		if renewed {
			e.runtime.MarkRenewed(time.Now().UTC())
		}

		if !renewed && e.leader.Swap(false) {
			e.runtime.MarkLeaderLost(time.Now().UTC())
			e.metrics.SetSchedulerLeader(false)
			e.log.Warn("scheduler leadership lost", "snapshot", e.runtime.Snapshot(e.cfg))
		}

		return nil
	}

	acquired, err := e.acquire(ctx)
	if err != nil {
		return err
	}

	if acquired && !e.leader.Swap(true) {
		now := time.Now().UTC()
		e.runtime.MarkLeaderAcquired(now)
		e.metrics.SetSchedulerLeader(true)
		e.log.Info("scheduler leadership acquired", "snapshot", e.runtime.Snapshot(e.cfg))
	}

	return nil
}

func (e *LeaderElector) acquire(ctx context.Context) (bool, error) {
	acquired, err := e.redis.SetNX(
		ctx,
		e.cfg.Scheduler.LeaderLockKey,
		e.instanceID,
		e.cfg.Scheduler.LeaderTTL,
	).Result()
	if err != nil {
		return false, fmt.Errorf("acquire scheduler leader lock: %w", err)
	}

	return acquired, nil
}

func (e *LeaderElector) renew(ctx context.Context) (bool, error) {
	result, err := leaderRenewScript.Run(
		ctx,
		e.redis,
		[]string{e.cfg.Scheduler.LeaderLockKey},
		e.instanceID,
		e.cfg.Scheduler.LeaderTTL.Milliseconds(),
	).Int()
	if err != nil {
		return false, fmt.Errorf("renew scheduler leader lock: %w", err)
	}

	return result == 1, nil
}

func (e *LeaderElector) releaseOnShutdown() {
	if !e.IsLeader() {
		return
	}

	releaseCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if _, err := leaderReleaseScript.Run(
		releaseCtx,
		e.redis,
		[]string{e.cfg.Scheduler.LeaderLockKey},
		e.instanceID,
	).Int(); err != nil {
		e.log.Error("release scheduler leader lock", "error", err)
	}

	e.leader.Store(false)
	e.runtime.MarkLeaderLost(time.Now().UTC())
	e.metrics.SetSchedulerLeader(false)
}
