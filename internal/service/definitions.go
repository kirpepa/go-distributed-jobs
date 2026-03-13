package service

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
	"github.com/replace-me/go-distributed-jobs/internal/schedule"
	"github.com/replace-me/go-distributed-jobs/internal/storage/repositories"
)

type DefinitionsService struct {
	repository *repositories.DefinitionRepository
}

type CreateDefinitionInput struct {
	Name               string
	JobType            string
	Payload            json.RawMessage
	CronExpression     *string
	MaxRetries         int
	RetryBackoffSec    int
	TimeoutSec         *int
	DedupKeyTemplate   *string
	RateLimitPerMinute *int
	IsActive           bool
}

type UpdateDefinitionInput struct {
	ID                 string
	Name               string
	Payload            json.RawMessage
	CronExpression     *string
	MaxRetries         int
	RetryBackoffSec    int
	TimeoutSec         *int
	DedupKeyTemplate   *string
	RateLimitPerMinute *int
	IsActive           bool
}

type ListDefinitionsInput struct {
	IsActive *bool
	RootOnly bool
	Limit    int
	Offset   int
}

type ListDefinitionsResult struct {
	Items  []domain.JobDefinition
	Limit  int
	Offset int
}

func NewDefinitionsService(pool *pgxpool.Pool) *DefinitionsService {
	return &DefinitionsService{
		repository: repositories.NewDefinitionRepository(pool),
	}
}

func (s *DefinitionsService) Create(ctx context.Context, input CreateDefinitionInput) (domain.JobDefinition, error) {
	jobType := domain.JobType(strings.TrimSpace(input.JobType))
	definition := domain.JobDefinition{
		Name:             strings.TrimSpace(input.Name),
		JobType:          jobType,
		Payload:          input.Payload,
		DedupKeyTemplate: trimOptionalString(input.DedupKeyTemplate),
	}
	if err := validateDefinition(definition); err != nil {
		return domain.JobDefinition{}, err
	}

	scheduleType, cronExpression, nextRunAt, err := buildScheduleState(nil, input.CronExpression)
	if err != nil {
		return domain.JobDefinition{}, err
	}

	return s.repository.Create(ctx, repositories.CreateJobDefinitionParams{
		Name:               definition.Name,
		JobType:            jobType,
		Payload:            repositories.JSONValue(input.Payload),
		ScheduleType:       scheduleType,
		CronExpression:     cronExpression,
		NextRunAt:          nextRunAt,
		MaxRetries:         input.MaxRetries,
		RetryBackoffSec:    input.RetryBackoffSec,
		TimeoutSec:         input.TimeoutSec,
		DedupKeyTemplate:   trimOptionalString(input.DedupKeyTemplate),
		RateLimitPerMinute: input.RateLimitPerMinute,
		IsActive:           input.IsActive,
	})
}

func (s *DefinitionsService) GetByID(ctx context.Context, id string) (domain.JobDefinition, error) {
	return s.repository.GetByID(ctx, id)
}

func (s *DefinitionsService) Update(ctx context.Context, input UpdateDefinitionInput) (domain.JobDefinition, error) {
	current, err := s.repository.GetByID(ctx, input.ID)
	if err != nil {
		return domain.JobDefinition{}, err
	}

	parentDefinitionIDs, err := s.repository.ListParentDefinitionIDs(ctx, input.ID)
	if err != nil {
		return domain.JobDefinition{}, err
	}

	newCronExpression := trimOptionalString(input.CronExpression)
	if len(parentDefinitionIDs) > 0 && newCronExpression != nil {
		return domain.JobDefinition{}, domain.ErrDefinitionDependencyScheduledChild
	}

	nextDefinition := current
	nextDefinition.Name = strings.TrimSpace(input.Name)
	nextDefinition.Payload = input.Payload
	nextDefinition.CronExpression = newCronExpression
	nextDefinition.MaxRetries = input.MaxRetries
	nextDefinition.RetryBackoffSec = input.RetryBackoffSec
	nextDefinition.TimeoutSec = input.TimeoutSec
	nextDefinition.DedupKeyTemplate = trimOptionalString(input.DedupKeyTemplate)
	nextDefinition.RateLimitPerMinute = input.RateLimitPerMinute
	nextDefinition.IsActive = input.IsActive

	if err := validateDefinition(nextDefinition); err != nil {
		return domain.JobDefinition{}, err
	}

	scheduleType, cronExpression, nextRunAt, err := buildScheduleState(current.CronExpression, input.CronExpression)
	if err != nil {
		return domain.JobDefinition{}, err
	}

	return s.repository.Update(ctx, repositories.UpdateJobDefinitionParams{
		ID:                 input.ID,
		Name:               strings.TrimSpace(input.Name),
		Payload:            repositories.JSONValue(input.Payload),
		ScheduleType:       scheduleType,
		CronExpression:     cronExpression,
		ResetSchedule:      !equalOptionalStrings(current.CronExpression, cronExpression),
		NextRunAt:          nextRunAt,
		MaxRetries:         input.MaxRetries,
		RetryBackoffSec:    input.RetryBackoffSec,
		TimeoutSec:         input.TimeoutSec,
		DedupKeyTemplate:   trimOptionalString(input.DedupKeyTemplate),
		RateLimitPerMinute: input.RateLimitPerMinute,
		IsActive:           input.IsActive,
	})
}

func (s *DefinitionsService) List(ctx context.Context, input ListDefinitionsInput) (ListDefinitionsResult, error) {
	items, err := s.repository.List(ctx, repositories.ListDefinitionsFilter{
		IsActive: input.IsActive,
		RootOnly: input.RootOnly,
		Limit:    input.Limit,
		Offset:   input.Offset,
	})
	if err != nil {
		return ListDefinitionsResult{}, err
	}

	return ListDefinitionsResult{
		Items:  items,
		Limit:  input.Limit,
		Offset: input.Offset,
	}, nil
}

func buildScheduleState(current, requested *string) (string, *string, *time.Time, error) {
	cronExpression := trimOptionalString(requested)
	if cronExpression == nil {
		return "manual", nil, nil, nil
	}

	if current != nil && cronExpression != nil && *current == *cronExpression {
		return "cron", cronExpression, nil, nil
	}

	nextRun, err := schedule.NextRun(*cronExpression, time.Now().UTC())
	if err != nil {
		return "", nil, nil, fmt.Errorf("%w: %v", domain.ErrInvalidCronExpression, err)
	}

	return "cron", cronExpression, &nextRun, nil
}

func equalOptionalStrings(left, right *string) bool {
	switch {
	case left == nil && right == nil:
		return true
	case left == nil || right == nil:
		return false
	default:
		return *left == *right
	}
}

func trimOptionalString(value *string) *string {
	if value == nil {
		return nil
	}

	trimmed := strings.TrimSpace(*value)
	if trimmed == "" {
		return nil
	}

	return &trimmed
}

func validateDefinition(definition domain.JobDefinition) error {
	if err := domain.ValidateJobDefinitionPayload(definition.JobType, definition.Payload); err != nil {
		return err
	}

	if err := domain.ValidateDedupKeyTemplate(definition, definition.Payload); err != nil {
		return err
	}

	return nil
}
