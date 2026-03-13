package service

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
	obsmetrics "github.com/replace-me/go-distributed-jobs/internal/metrics"
	"github.com/replace-me/go-distributed-jobs/internal/queue"
	"github.com/replace-me/go-distributed-jobs/internal/storage/repositories"
)

type DAGService struct {
	pool        *pgxpool.Pool
	jobsTopic   string
	serviceName string
	metrics     *obsmetrics.Metrics
}

type SetDefinitionDependenciesInput struct {
	JobDefinitionID     string
	ParentDefinitionIDs []string
}

type CreateExecutionGroupResult struct {
	Created          bool
	ExecutionGroupID string
	RootInstance     domain.JobInstance
	InstancesCreated int
}

func NewDAGService(pool *pgxpool.Pool, jobsTopic, serviceName string, metrics *obsmetrics.Metrics) *DAGService {
	return &DAGService{
		pool:        pool,
		jobsTopic:   jobsTopic,
		serviceName: serviceName,
		metrics:     metrics,
	}
}

func (s *DAGService) SetDefinitionDependencies(ctx context.Context, input SetDefinitionDependenciesInput) ([]string, error) {
	parentDefinitionIDs := uniqueSortedIDs(input.ParentDefinitionIDs)
	for _, parentDefinitionID := range parentDefinitionIDs {
		if parentDefinitionID == input.JobDefinitionID {
			return nil, domain.ErrDefinitionDependencySelf
		}
	}

	err := repositories.WithTransaction(ctx, s.pool, func(tx pgx.Tx) error {
		definitionsRepo := repositories.NewDefinitionRepository(tx)

		childDefinition, err := definitionsRepo.GetByID(ctx, input.JobDefinitionID)
		if err != nil {
			return err
		}

		if childDefinition.CronExpression != nil && len(parentDefinitionIDs) > 0 {
			return domain.ErrDefinitionDependencyScheduledChild
		}

		if len(parentDefinitionIDs) > 0 {
			parents, err := definitionsRepo.ListByIDs(ctx, parentDefinitionIDs)
			if err != nil {
				return err
			}
			if len(parents) != len(parentDefinitionIDs) {
				return fmt.Errorf("%w: one or more parent definitions not found", domain.ErrJobDefinitionNotFound)
			}
		}

		edges, err := definitionsRepo.ListAllDependencies(ctx)
		if err != nil {
			return err
		}

		if wouldCreateDefinitionCycle(input.JobDefinitionID, parentDefinitionIDs, edges) {
			return domain.ErrDefinitionDependencyCycle
		}

		if err := definitionsRepo.ReplaceDependencies(ctx, input.JobDefinitionID, parentDefinitionIDs); err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	return parentDefinitionIDs, nil
}

func (s *DAGService) ListDefinitionDependencies(ctx context.Context, jobDefinitionID string) ([]string, error) {
	definitionsRepo := repositories.NewDefinitionRepository(s.pool)
	if _, err := definitionsRepo.GetByID(ctx, jobDefinitionID); err != nil {
		return nil, err
	}

	return definitionsRepo.ListParentDefinitionIDs(ctx, jobDefinitionID)
}

func (s *DAGService) CreateManual(ctx context.Context, rootDefinitionID string, payloadOverride json.RawMessage) (CreateExecutionGroupResult, error) {
	return s.createExecutionGroup(ctx, createExecutionGroupInput{
		RootDefinitionID:    rootDefinitionID,
		RootTriggerSource:   domain.JobTriggerSourceManual,
		ScheduledAt:         time.Now().UTC(),
		RootPayloadOverride: payloadOverride,
		Metadata: map[string]any{
			"source":  "api",
			"service": s.serviceName,
			"reason":  "manual_dag_run",
		},
	})
}

func (s *DAGService) CreateScheduled(ctx context.Context, rootDefinitionID string, scheduledAt time.Time) (CreateExecutionGroupResult, error) {
	return s.createExecutionGroup(ctx, createExecutionGroupInput{
		RootDefinitionID:  rootDefinitionID,
		RootTriggerSource: domain.JobTriggerSourceScheduler,
		ScheduledAt:       scheduledAt,
		Metadata: map[string]any{
			"source":      "scheduler",
			"service":     s.serviceName,
			"reason":      "cron_dag_run",
			"leader_only": true,
		},
	})
}

func (s *DAGService) ReleaseChildrenAfterSuccessTx(ctx context.Context, tx pgx.Tx, completedInstance domain.JobInstance) ([]domain.JobInstance, error) {
	instancesRepo := repositories.NewJobInstanceRepository(tx)
	definitionsRepo := repositories.NewDefinitionRepository(tx)
	outboxRepo := repositories.NewOutboxRepository(tx)

	if err := instancesRepo.MarkDependenciesResolvedByParent(ctx, completedInstance.ID); err != nil {
		return nil, err
	}

	children, err := instancesRepo.ListDirectChildInstances(ctx, completedInstance.ID)
	if err != nil {
		return nil, err
	}

	releasable := make([]domain.JobInstance, 0)
	releasableDefinitionIDs := make([]string, 0)
	now := time.Now().UTC()

	for _, child := range children {
		if child.ExecutionGroupID != completedInstance.ExecutionGroupID || child.Status != domain.JobInstanceStatusBlocked {
			continue
		}

		hasUnresolved, err := instancesRepo.HasUnresolvedDependencies(ctx, child.ID)
		if err != nil {
			return nil, err
		}
		if hasUnresolved {
			continue
		}

		released, changed, err := instancesRepo.ReleaseBlocked(ctx, child.ID, now)
		if err != nil {
			return nil, err
		}
		if !changed {
			continue
		}

		releasable = append(releasable, released)
		releasableDefinitionIDs = append(releasableDefinitionIDs, released.JobDefinitionID)
	}

	if len(releasable) == 0 {
		return nil, nil
	}

	definitions, err := definitionsRepo.ListByIDs(ctx, uniqueSortedIDs(releasableDefinitionIDs))
	if err != nil {
		return nil, err
	}

	for _, child := range releasable {
		definition := definitions[child.JobDefinitionID]
		if err := s.createDispatchOutbox(ctx, outboxRepo, child, definition, now, map[string]any{
			"source":             "worker",
			"service":            s.serviceName,
			"reason":             "dependency_release",
			"execution_group_id": child.ExecutionGroupID,
		}); err != nil {
			return nil, err
		}

		s.metrics.DAGChildrenReleased()
	}

	return releasable, nil
}

func (s *DAGService) CancelDescendantsTx(
	ctx context.Context,
	tx pgx.Tx,
	completedInstance domain.JobInstance,
	upstreamStatus domain.JobInstanceStatus,
) ([]domain.JobInstance, error) {
	instancesRepo := repositories.NewJobInstanceRepository(tx)

	cancelled := make([]domain.JobInstance, 0)
	visited := make(map[string]struct{})
	queueIDs := []string{completedInstance.ID}
	finishedAt := time.Now().UTC()
	result, errorMessage, err := dependencyCancellationOutcome(completedInstance, upstreamStatus)
	if err != nil {
		return nil, err
	}

	for len(queueIDs) > 0 {
		parentInstanceID := queueIDs[0]
		queueIDs = queueIDs[1:]

		if err := instancesRepo.MarkDependenciesBlockedByParent(ctx, parentInstanceID); err != nil {
			return nil, err
		}

		children, err := instancesRepo.ListDirectChildInstances(ctx, parentInstanceID)
		if err != nil {
			return nil, err
		}

		for _, child := range children {
			if child.ExecutionGroupID != completedInstance.ExecutionGroupID {
				continue
			}

			if _, ok := visited[child.ID]; ok {
				continue
			}
			visited[child.ID] = struct{}{}

			updated, changed, err := instancesRepo.CancelByDependency(ctx, child.ID, result, errorMessage, finishedAt)
			if err != nil {
				return nil, err
			}
			if changed {
				cancelled = append(cancelled, updated)
				s.metrics.DAGChildrenCancelled()
				s.metrics.JobsCancelled()
			}

			queueIDs = append(queueIDs, child.ID)
		}
	}

	return cancelled, nil
}

type createExecutionGroupInput struct {
	RootDefinitionID    string
	RootTriggerSource   domain.JobTriggerSource
	ScheduledAt         time.Time
	RootPayloadOverride json.RawMessage
	Metadata            map[string]any
}

func (s *DAGService) createExecutionGroup(ctx context.Context, input createExecutionGroupInput) (CreateExecutionGroupResult, error) {
	var result CreateExecutionGroupResult
	groupCreated := true

	err := repositories.WithTransaction(ctx, s.pool, func(tx pgx.Tx) error {
		definitionsRepo := repositories.NewDefinitionRepository(tx)
		instancesRepo := repositories.NewJobInstanceRepository(tx)
		outboxRepo := repositories.NewOutboxRepository(tx)

		rootDefinition, err := definitionsRepo.GetByID(ctx, input.RootDefinitionID)
		if err != nil {
			return err
		}

		if !rootDefinition.IsActive {
			return domain.ErrJobDefinitionInactive
		}

		edges, err := definitionsRepo.ListAllDependencies(ctx)
		if err != nil {
			return err
		}

		graph := buildDefinitionGraph(edges)
		if len(graph.parents[input.RootDefinitionID]) > 0 {
			if input.RootTriggerSource == domain.JobTriggerSourceManual {
				return domain.ErrJobDefinitionManualTriggerRequiresRoot
			}

			return domain.ErrDefinitionDependencyScheduledChild
		}

		reachable := graph.reachableFrom(input.RootDefinitionID)
		reachableSet := make(map[string]struct{}, len(reachable))
		for _, definitionID := range reachable {
			reachableSet[definitionID] = struct{}{}
		}

		for _, definitionID := range reachable {
			for _, parentDefinitionID := range graph.parents[definitionID] {
				if _, ok := reachableSet[parentDefinitionID]; !ok {
					return domain.ErrJobDefinitionDAGRunIncomplete
				}
			}
		}

		order, err := graph.topologicalOrder(reachable)
		if err != nil {
			return fmt.Errorf("build DAG execution order: %w", err)
		}

		definitions, err := definitionsRepo.ListByIDs(ctx, reachable)
		if err != nil {
			return err
		}
		if len(definitions) != len(reachable) {
			return fmt.Errorf("%w: one or more DAG definitions not found", domain.ErrJobDefinitionNotFound)
		}

		executionGroupID, err := domain.NewUUID()
		if err != nil {
			return err
		}

		createdInstances := make(map[string]domain.JobInstance, len(order))
		for _, definitionID := range order {
			definition := definitions[definitionID]
			parentDefinitionIDs := graph.parents[definitionID]

			status := domain.JobInstanceStatusBlocked
			if len(parentDefinitionIDs) == 0 {
				status = domain.JobInstanceStatusPending
			}

			payload := definition.Payload
			if definitionID == input.RootDefinitionID && len(input.RootPayloadOverride) > 0 {
				payload = cloneRawJSON(input.RootPayloadOverride)
			}
			if definitionID == input.RootDefinitionID && len(input.RootPayloadOverride) > 0 {
				overrideDefinition := definition
				overrideDefinition.Payload = payload
				if err := validateDefinition(overrideDefinition); err != nil {
					return err
				}
			}

			rawMetadata, err := json.Marshal(mergeMetadata(input.Metadata, map[string]any{
				"execution_mode":     "dag",
				"execution_group_id": executionGroupID,
				"root_definition_id": input.RootDefinitionID,
			}))
			if err != nil {
				return fmt.Errorf("marshal DAG job metadata: %w", err)
			}

			params := repositories.CreateJobInstanceParams{
				JobDefinitionID:  definition.ID,
				ExecutionGroupID: executionGroupID,
				Status:           status,
				TriggerSource:    input.RootTriggerSource,
				ScheduledAt:      input.ScheduledAt,
				AvailableAt:      input.ScheduledAt,
				Attempt:          0,
				MaxAttempts:      definition.MaxRetries + 1,
				Payload:          repositories.JSONValue(payload),
				Metadata:         rawMetadata,
			}
			if definitionID != input.RootDefinitionID {
				params.TriggerSource = domain.JobTriggerSourceDependency
			}

			var instance domain.JobInstance
			switch {
			case definitionID == input.RootDefinitionID && input.RootTriggerSource == domain.JobTriggerSourceScheduler:
				createdRoot, created, err := instancesRepo.CreateScheduled(ctx, params)
				if err != nil {
					return err
				}
				if !created {
					groupCreated = false
					return nil
				}
				instance = createdRoot
			default:
				createdInstance, err := instancesRepo.CreateManual(ctx, params)
				if err != nil {
					return err
				}
				instance = createdInstance
			}

			createdInstances[definitionID] = instance
		}

		if !groupCreated {
			result = CreateExecutionGroupResult{Created: false}
			return nil
		}

		for _, definitionID := range order {
			parentDefinitionIDs := graph.parents[definitionID]
			if len(parentDefinitionIDs) == 0 {
				continue
			}

			parentInstanceIDs := make([]string, 0, len(parentDefinitionIDs))
			for _, parentDefinitionID := range parentDefinitionIDs {
				parentInstanceIDs = append(parentInstanceIDs, createdInstances[parentDefinitionID].ID)
			}

			if err := instancesRepo.CreateDependencies(ctx, createdInstances[definitionID].ID, parentInstanceIDs); err != nil {
				return err
			}
		}

		rootInstance := createdInstances[input.RootDefinitionID]
		rootDefinition = definitions[input.RootDefinitionID]
		if err := s.createDispatchOutbox(ctx, outboxRepo, rootInstance, rootDefinition, input.ScheduledAt, mergeMetadata(input.Metadata, map[string]any{
			"execution_mode":     "dag",
			"execution_group_id": executionGroupID,
			"root_definition_id": input.RootDefinitionID,
			"reason":             "dag_root_dispatch",
		})); err != nil {
			return err
		}

		result = CreateExecutionGroupResult{
			Created:          true,
			ExecutionGroupID: executionGroupID,
			RootInstance:     rootInstance,
			InstancesCreated: len(createdInstances),
		}

		return nil
	})
	if err != nil {
		return CreateExecutionGroupResult{}, err
	}

	if result.Created {
		for range result.InstancesCreated {
			s.metrics.JobsCreated()
		}
		if result.InstancesCreated > 1 {
			s.metrics.DAGRunsCreated()
		}
	}

	return result, nil
}

func (s *DAGService) createDispatchOutbox(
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
		Topic:         s.jobsTopic,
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

func dependencyCancellationOutcome(completedInstance domain.JobInstance, upstreamStatus domain.JobInstanceStatus) ([]byte, string, error) {
	result, err := json.Marshal(map[string]any{
		"ok":                       false,
		"executor":                 "dag",
		"cancelled_by_dependency":  true,
		"upstream_job_instance_id": completedInstance.ID,
		"upstream_status":          upstreamStatus,
		"execution_group_id":       completedInstance.ExecutionGroupID,
	})
	if err != nil {
		return nil, "", fmt.Errorf("marshal dependency cancellation result: %w", err)
	}

	message := fmt.Sprintf("job cancelled because upstream dependency %s finished as %s", completedInstance.ID, upstreamStatus)
	return result, message, nil
}

func mergeMetadata(base map[string]any, extra map[string]any) map[string]any {
	result := make(map[string]any, len(base)+len(extra))
	for key, value := range base {
		result[key] = value
	}
	for key, value := range extra {
		result[key] = value
	}

	return result
}

func uniqueSortedIDs(values []string) []string {
	if len(values) == 0 {
		return nil
	}

	seen := make(map[string]struct{}, len(values))
	items := make([]string, 0, len(values))
	for _, value := range values {
		trimmed := strings.TrimSpace(value)
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; ok {
			continue
		}

		seen[trimmed] = struct{}{}
		items = append(items, trimmed)
	}

	sort.Strings(items)
	return items
}
