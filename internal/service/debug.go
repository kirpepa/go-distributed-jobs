package service

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/replace-me/go-distributed-jobs/internal/config"
	"github.com/replace-me/go-distributed-jobs/internal/domain"
	"github.com/replace-me/go-distributed-jobs/internal/storage/repositories"
)

type DebugService struct {
	pool  *pgxpool.Pool
	redis *redis.Client
	cfg   config.Config
}

type ListOutboxInput struct {
	Status      *string
	Topic       *string
	EventType   *string
	AggregateID *string
	Limit       int
	Offset      int
}

type ListOutboxResult struct {
	Items        []domain.OutboxMessage
	Limit        int
	Offset       int
	StatusCounts map[string]int64
}

type JobsSummary struct {
	Total                int64            `json:"total"`
	ExecutionGroupsTotal int64            `json:"execution_groups_total"`
	ByStatus             map[string]int64 `json:"by_status"`
	ObservedAt           time.Time        `json:"observed_at"`
}

type SchedulerLeaderSnapshot struct {
	LockKey          string    `json:"lock_key"`
	LeaderInstanceID *string   `json:"leader_instance_id,omitempty"`
	LeaderPresent    bool      `json:"leader_present"`
	LeaseTTL         string    `json:"lease_ttl,omitempty"`
	LeaseTTLMS       int64     `json:"lease_ttl_ms,omitempty"`
	RenewInterval    string    `json:"renew_interval"`
	PlannerEnabled   bool      `json:"planner_enabled"`
	RecoveryEnabled  bool      `json:"recovery_enabled"`
	RelayEnabled     bool      `json:"relay_enabled"`
	ObservedAt       time.Time `json:"observed_at"`
}

type SystemSummary struct {
	Service         string                  `json:"service"`
	AppEnv          string                  `json:"app_env"`
	Jobs            JobsSummary             `json:"jobs"`
	OutboxPending   int                     `json:"outbox_pending"`
	OutboxByStatus  map[string]int64        `json:"outbox_by_status"`
	SchedulerLeader SchedulerLeaderSnapshot `json:"scheduler_leader"`
	ObservedAt      time.Time               `json:"observed_at"`
}

func NewDebugService(pool *pgxpool.Pool, redisClient *redis.Client, cfg config.Config) *DebugService {
	return &DebugService{
		pool:  pool,
		redis: redisClient,
		cfg:   cfg,
	}
}

func (s *DebugService) ListOutbox(ctx context.Context, input ListOutboxInput) (ListOutboxResult, error) {
	repo := repositories.NewOutboxRepository(s.pool)

	items, err := repo.List(ctx, repositories.ListOutboxFilter{
		Status:      input.Status,
		Topic:       input.Topic,
		EventType:   input.EventType,
		AggregateID: input.AggregateID,
		Limit:       input.Limit,
		Offset:      input.Offset,
	})
	if err != nil {
		return ListOutboxResult{}, err
	}

	counts, err := repo.CountByStatus(ctx)
	if err != nil {
		return ListOutboxResult{}, err
	}

	return ListOutboxResult{
		Items:        items,
		Limit:        input.Limit,
		Offset:       input.Offset,
		StatusCounts: counts,
	}, nil
}

func (s *DebugService) ListStuckJobs(ctx context.Context, limit int) ([]domain.JobInstance, error) {
	return repositories.NewJobInstanceRepository(s.pool).ListRecoverableRunning(ctx, s.defaultExecutionTimeoutSeconds(), limit)
}

func (s *DebugService) JobsSummary(ctx context.Context) (JobsSummary, error) {
	repo := repositories.NewJobInstanceRepository(s.pool)

	counts, err := repo.CountByStatus(ctx)
	if err != nil {
		return JobsSummary{}, err
	}

	executionGroupsTotal, err := repo.CountExecutionGroups(ctx)
	if err != nil {
		return JobsSummary{}, err
	}

	var total int64
	for _, count := range counts {
		total += count
	}

	return JobsSummary{
		Total:                total,
		ExecutionGroupsTotal: executionGroupsTotal,
		ByStatus:             counts,
		ObservedAt:           time.Now().UTC(),
	}, nil
}

func (s *DebugService) OutboxPendingCount(ctx context.Context) (int, error) {
	return repositories.NewOutboxRepository(s.pool).CountPending(ctx)
}

func (s *DebugService) StuckJobsCount(ctx context.Context) (int, error) {
	return repositories.NewJobInstanceRepository(s.pool).CountRecoverableRunning(ctx, s.defaultExecutionTimeoutSeconds())
}

func (s *DebugService) SchedulerLeader(ctx context.Context) (SchedulerLeaderSnapshot, error) {
	value, err := s.redis.Get(ctx, s.cfg.Scheduler.LeaderLockKey).Result()
	if err != nil && err != redis.Nil {
		return SchedulerLeaderSnapshot{}, err
	}
	leaderPresent := err == nil && value != ""

	ttl, err := s.redis.PTTL(ctx, s.cfg.Scheduler.LeaderLockKey).Result()
	if err != nil && err != redis.Nil {
		return SchedulerLeaderSnapshot{}, err
	}

	snapshot := SchedulerLeaderSnapshot{
		LockKey:         s.cfg.Scheduler.LeaderLockKey,
		LeaderPresent:   leaderPresent,
		RenewInterval:   s.cfg.Scheduler.LeaderRenewInterval.String(),
		PlannerEnabled:  leaderPresent,
		RecoveryEnabled: leaderPresent,
		RelayEnabled:    true,
		ObservedAt:      time.Now().UTC(),
	}

	if snapshot.LeaderPresent {
		snapshot.LeaderInstanceID = &value
		if ttl > 0 {
			snapshot.LeaseTTL = ttl.String()
			snapshot.LeaseTTLMS = ttl.Milliseconds()
		}
	}

	return snapshot, nil
}

func (s *DebugService) SystemSummary(ctx context.Context) (SystemSummary, error) {
	jobs, err := s.JobsSummary(ctx)
	if err != nil {
		return SystemSummary{}, err
	}

	outboxRepo := repositories.NewOutboxRepository(s.pool)
	outboxPending, err := outboxRepo.CountPending(ctx)
	if err != nil {
		return SystemSummary{}, err
	}

	outboxByStatus, err := outboxRepo.CountByStatus(ctx)
	if err != nil {
		return SystemSummary{}, err
	}

	schedulerLeader, err := s.SchedulerLeader(ctx)
	if err != nil {
		return SystemSummary{}, err
	}

	return SystemSummary{
		Service:         s.cfg.ServiceName,
		AppEnv:          s.cfg.AppEnv,
		Jobs:            jobs,
		OutboxPending:   outboxPending,
		OutboxByStatus:  outboxByStatus,
		SchedulerLeader: schedulerLeader,
		ObservedAt:      time.Now().UTC(),
	}, nil
}

func (s *DebugService) defaultExecutionTimeoutSeconds() int {
	value := int(s.cfg.Scheduler.DefaultExecutionTimeout.Seconds())
	if value <= 0 {
		return 1
	}

	return value
}
