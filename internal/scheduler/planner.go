package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/replace-me/go-distributed-jobs/internal/config"
	obsmetrics "github.com/replace-me/go-distributed-jobs/internal/metrics"
	"github.com/replace-me/go-distributed-jobs/internal/schedule"
	"github.com/replace-me/go-distributed-jobs/internal/service"
	"github.com/replace-me/go-distributed-jobs/internal/storage/repositories"
)

const (
	plannerDefinitionBatchLimit = 100
	plannerCatchupLimit         = 16
)

type Planner struct {
	pool    *pgxpool.Pool
	cfg     config.Config
	log     *slog.Logger
	leader  *LeaderElector
	metrics *obsmetrics.Metrics
	dag     *service.DAGService
}

func NewPlanner(pool *pgxpool.Pool, cfg config.Config, log *slog.Logger, leader *LeaderElector, metrics *obsmetrics.Metrics) *Planner {
	return &Planner{
		pool:    pool,
		cfg:     cfg,
		log:     log,
		leader:  leader,
		metrics: metrics,
		dag:     service.NewDAGService(pool, cfg.Kafka.JobsTopic, cfg.ServiceName, metrics),
	}
}

func (p *Planner) Run(ctx context.Context) error {
	p.log.Info(
		"scheduler cron planner started",
		"interval", p.cfg.Scheduler.PlannerInterval.String(),
	)

	ticker := time.NewTicker(p.cfg.Scheduler.PlannerInterval)
	defer ticker.Stop()

	timer := time.NewTimer(0)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			p.log.Info("scheduler cron planner stopped")
			return nil
		case <-timer.C:
		case <-ticker.C:
		}

		if !p.leader.IsLeader() {
			continue
		}

		if err := p.process(ctx); err != nil {
			if ctx.Err() != nil {
				p.log.Info("scheduler cron planner stopped")
				return nil
			}

			p.log.Error("process cron planner batch", "error", err)
		}
	}
}

func (p *Planner) process(ctx context.Context) error {
	definitionsRepo := repositories.NewDefinitionRepository(p.pool)

	definitions, err := definitionsRepo.ListPlannableCronDefinitions(ctx, time.Now().UTC(), plannerDefinitionBatchLimit)
	if err != nil {
		return err
	}

	for _, definition := range definitions {
		if ctx.Err() != nil || !p.leader.IsLeader() {
			return nil
		}

		if err := p.planDefinition(ctx, definition.ID); err != nil {
			p.log.Error("plan cron definition", "error", err, "job_definition_id", definition.ID)
		}
	}

	return nil
}

func (p *Planner) planDefinition(ctx context.Context, definitionID string) error {
	definitionsRepo := repositories.NewDefinitionRepository(p.pool)

	definition, err := definitionsRepo.GetByID(ctx, definitionID)
	if err != nil {
		return err
	}

	if !definition.IsActive || definition.CronExpression == nil {
		return nil
	}

	sched, err := schedule.ParseCron(*definition.CronExpression)
	if err != nil {
		return fmt.Errorf("parse cron definition schedule: %w", err)
	}

	now := time.Now().UTC()
	nextRun := definition.NextRunAt
	if nextRun == nil {
		initial := sched.Next(definition.CreatedAt.UTC())
		nextRun = &initial
	}

	dueSlots := make([]time.Time, 0, plannerCatchupLimit)
	candidate := nextRun.UTC()
	for !candidate.After(now) && len(dueSlots) < plannerCatchupLimit {
		dueSlots = append(dueSlots, candidate)
		candidate = sched.Next(candidate)
	}

	lastScheduled := definition.LastScheduledAt
	for _, slot := range dueSlots {
		result, err := p.dag.CreateScheduled(ctx, definition.ID, slot)
		if err != nil {
			return err
		}

		slotCopy := slot
		lastScheduled = &slotCopy

		if !result.Created {
			continue
		}

		p.log.Info(
			"planned DAG execution group",
			"job_definition_id", definition.ID,
			"execution_group_id", result.ExecutionGroupID,
			"root_job_instance_id", result.RootInstance.ID,
			"instances_created", result.InstancesCreated,
			"scheduled_at", slot,
		)
	}

	if err := definitionsRepo.UpdateScheduleCursor(ctx, definition.ID, lastScheduled, candidate); err != nil {
		return err
	}

	if len(dueSlots) > 0 {
		p.log.Info(
			"updated cron definition schedule cursor",
			"job_definition_id", definition.ID,
			"planned_slots", len(dueSlots),
			"next_run_at", candidate,
		)
	}

	return nil
}
