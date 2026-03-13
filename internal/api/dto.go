package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
	"github.com/replace-me/go-distributed-jobs/internal/schedule"
	"github.com/replace-me/go-distributed-jobs/internal/service"
)

const (
	defaultListLimit = 20
	maxListLimit     = 100
	maxBodyBytes     = 1 << 20
)

type createDefinitionRequest struct {
	Name               string          `json:"name"`
	JobType            string          `json:"job_type"`
	Payload            json.RawMessage `json:"payload"`
	CronExpression     *string         `json:"cron_expression"`
	MaxRetries         *int            `json:"max_retries"`
	RetryBackoffSec    *int            `json:"retry_backoff_sec"`
	TimeoutSec         *int            `json:"timeout_sec"`
	DedupKeyTemplate   *string         `json:"dedup_key_template"`
	RateLimitPerMinute *int            `json:"rate_limit_per_minute"`
	IsActive           *bool           `json:"is_active"`
}

type updateDefinitionRequest struct {
	Name               string          `json:"name"`
	Payload            json.RawMessage `json:"payload"`
	CronExpression     *string         `json:"cron_expression"`
	MaxRetries         *int            `json:"max_retries"`
	RetryBackoffSec    *int            `json:"retry_backoff_sec"`
	TimeoutSec         *int            `json:"timeout_sec"`
	DedupKeyTemplate   *string         `json:"dedup_key_template"`
	RateLimitPerMinute *int            `json:"rate_limit_per_minute"`
	IsActive           *bool           `json:"is_active"`
}

type createJobRequest struct {
	JobDefinitionID string          `json:"job_definition_id"`
	PayloadOverride json.RawMessage `json:"payload_override"`
}

type setDefinitionDependenciesRequest struct {
	ParentDefinitionIDs []string `json:"parent_definition_ids"`
}

type definitionResponse struct {
	ID                 string          `json:"id"`
	Name               string          `json:"name"`
	JobType            string          `json:"job_type"`
	Payload            json.RawMessage `json:"payload"`
	CronExpression     *string         `json:"cron_expression,omitempty"`
	MaxRetries         int             `json:"max_retries"`
	RetryBackoffSec    int             `json:"retry_backoff_sec"`
	TimeoutSec         *int            `json:"timeout_sec,omitempty"`
	DedupKeyTemplate   *string         `json:"dedup_key_template,omitempty"`
	RateLimitPerMinute *int            `json:"rate_limit_per_minute,omitempty"`
	IsActive           bool            `json:"is_active"`
	LastScheduledAt    *time.Time      `json:"last_scheduled_at,omitempty"`
	NextRunAt          *time.Time      `json:"next_run_at,omitempty"`
	CreatedAt          time.Time       `json:"created_at"`
	UpdatedAt          time.Time       `json:"updated_at"`
}

type definitionDependenciesResponse struct {
	JobDefinitionID     string   `json:"job_definition_id"`
	ParentDefinitionIDs []string `json:"parent_definition_ids"`
}

type definitionListResponse struct {
	Items  []definitionResponse `json:"items"`
	Limit  int                  `json:"limit"`
	Offset int                  `json:"offset"`
}

type jobResponse struct {
	ID                string          `json:"id"`
	JobDefinitionID   string          `json:"job_definition_id"`
	ExecutionGroupID  string          `json:"execution_group_id"`
	Status            string          `json:"status"`
	TriggerSource     string          `json:"trigger_source"`
	ScheduledAt       time.Time       `json:"scheduled_at"`
	AvailableAt       time.Time       `json:"available_at"`
	StartedAt         *time.Time      `json:"started_at,omitempty"`
	FinishedAt        *time.Time      `json:"finished_at,omitempty"`
	HeartbeatAt       *time.Time      `json:"heartbeat_at,omitempty"`
	Attempt           int             `json:"attempt"`
	MaxAttempts       int             `json:"max_attempts"`
	Payload           json.RawMessage `json:"payload"`
	Result            json.RawMessage `json:"result"`
	Metadata          json.RawMessage `json:"metadata"`
	ErrorMessage      *string         `json:"error_message,omitempty"`
	CancelRequestedAt *time.Time      `json:"cancel_requested_at,omitempty"`
	CancelledAt       *time.Time      `json:"cancelled_at,omitempty"`
	CreatedAt         time.Time       `json:"created_at"`
	UpdatedAt         time.Time       `json:"updated_at"`
}

type listJobsResponse struct {
	Items  []jobResponse `json:"items"`
	Limit  int           `json:"limit"`
	Offset int           `json:"offset"`
}

type executionGroupResponse struct {
	ExecutionGroupID  string           `json:"execution_group_id"`
	RootDefinitionID  string           `json:"root_definition_id"`
	RootJobInstanceID string           `json:"root_job_instance_id"`
	RootJobStatus     string           `json:"root_job_status"`
	CreatedAt         time.Time        `json:"created_at"`
	ScheduledAt       time.Time        `json:"scheduled_at"`
	TotalJobs         int              `json:"total_jobs"`
	TerminalJobs      int              `json:"terminal_jobs"`
	BlockedJobs       int              `json:"blocked_jobs"`
	StatusCounts      map[string]int64 `json:"status_counts"`
}

type listExecutionGroupsResponse struct {
	Items  []executionGroupResponse `json:"items"`
	Limit  int                      `json:"limit"`
	Offset int                      `json:"offset"`
}

type executionGroupJobsResponse struct {
	ExecutionGroup executionGroupResponse `json:"execution_group"`
	Items          []jobResponse          `json:"items"`
	Limit          int                    `json:"limit"`
	Offset         int                    `json:"offset"`
}

type definitionGraphNodeResponse struct {
	ID             string    `json:"id"`
	Name           string    `json:"name"`
	JobType        string    `json:"job_type"`
	CronExpression *string   `json:"cron_expression,omitempty"`
	IsActive       bool      `json:"is_active"`
	IsRoot         bool      `json:"is_root"`
	ParentCount    int       `json:"parent_count"`
	ChildCount     int       `json:"child_count"`
	ParentIDs      []string  `json:"parent_ids"`
	ChildIDs       []string  `json:"child_ids"`
	CreatedAt      time.Time `json:"created_at"`
}

type definitionGraphEdgeResponse struct {
	ParentDefinitionID string `json:"parent_definition_id"`
	ChildDefinitionID  string `json:"child_definition_id"`
}

type definitionGraphResponse struct {
	FocusDefinitionID string                        `json:"focus_definition_id"`
	Nodes             []definitionGraphNodeResponse `json:"nodes"`
	Edges             []definitionGraphEdgeResponse `json:"edges"`
}

type executionGroupGraphNodeResponse struct {
	Job         jobResponse `json:"job"`
	ParentCount int         `json:"parent_count"`
	ChildCount  int         `json:"child_count"`
	ParentIDs   []string    `json:"parent_ids"`
	ChildIDs    []string    `json:"child_ids"`
}

type executionGroupGraphEdgeResponse struct {
	ParentJobInstanceID string `json:"parent_job_instance_id"`
	ChildJobInstanceID  string `json:"child_job_instance_id"`
	Status              string `json:"status"`
}

type executionGroupGraphResponse struct {
	ExecutionGroup executionGroupResponse            `json:"execution_group"`
	Nodes          []executionGroupGraphNodeResponse `json:"nodes"`
	Edges          []executionGroupGraphEdgeResponse `json:"edges"`
}

type outboxResponse struct {
	ID            string          `json:"id"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   string          `json:"aggregate_id"`
	EventType     string          `json:"event_type"`
	Topic         string          `json:"topic"`
	MessageKey    *string         `json:"message_key,omitempty"`
	Headers       json.RawMessage `json:"headers"`
	Payload       json.RawMessage `json:"payload"`
	Metadata      json.RawMessage `json:"metadata"`
	Status        string          `json:"status"`
	Attempts      int             `json:"attempts"`
	PublishAfter  time.Time       `json:"publish_after"`
	PublishedAt   *time.Time      `json:"published_at,omitempty"`
	ErrorMessage  *string         `json:"error_message,omitempty"`
	ClaimedAt     *time.Time      `json:"claimed_at,omitempty"`
	ClaimedBy     *string         `json:"claimed_by,omitempty"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
}

type listOutboxResponse struct {
	Items        []outboxResponse `json:"items"`
	Limit        int              `json:"limit"`
	Offset       int              `json:"offset"`
	StatusCounts map[string]int64 `json:"status_counts"`
}

func (r createDefinitionRequest) validate() (service.CreateDefinitionInput, validationErrors) {
	errs := validationErrors{}

	name := strings.TrimSpace(r.Name)
	if name == "" {
		errs.Add("name", "is required")
	}

	jobType := strings.TrimSpace(r.JobType)
	if jobType == "" {
		errs.Add("job_type", "is required")
	} else if !domain.IsSupportedJobType(domain.JobType(jobType)) {
		errs.Add("job_type", "must be one of noop, echo, http_call")
	}

	payload, err := normalizeJSONObject(r.Payload, true)
	if err != nil {
		errs.Add("payload", err.Error())
	}

	if value := intValue(r.MaxRetries, 0); value < 0 {
		errs.Add("max_retries", "must be zero or greater")
	}

	if value := intValue(r.RetryBackoffSec, 0); value < 0 {
		errs.Add("retry_backoff_sec", "must be zero or greater")
	}

	if r.TimeoutSec != nil && *r.TimeoutSec <= 0 {
		errs.Add("timeout_sec", "must be greater than zero")
	}

	if r.RateLimitPerMinute != nil && *r.RateLimitPerMinute <= 0 {
		errs.Add("rate_limit_per_minute", "must be greater than zero")
	}

	if cronExpression := trimOptionalString(r.CronExpression); cronExpression != nil {
		if _, err := schedule.ParseCron(*cronExpression); err != nil {
			errs.Add("cron_expression", "must be a valid standard cron expression")
		}
	}

	if len(errs) == 0 {
		definition := domain.JobDefinition{
			Name:             name,
			JobType:          domain.JobType(jobType),
			Payload:          payload,
			DedupKeyTemplate: trimOptionalString(r.DedupKeyTemplate),
		}

		if err := domain.ValidateJobDefinitionPayload(definition.JobType, definition.Payload); err != nil {
			errs.Add("payload", err.Error())
		}
		if err := domain.ValidateDedupKeyTemplate(definition, definition.Payload); err != nil {
			errs.Add("dedup_key_template", err.Error())
		}
	}

	if len(errs) > 0 {
		return service.CreateDefinitionInput{}, errs
	}

	return service.CreateDefinitionInput{
		Name:               name,
		JobType:            jobType,
		Payload:            payload,
		CronExpression:     trimOptionalString(r.CronExpression),
		MaxRetries:         intValue(r.MaxRetries, 0),
		RetryBackoffSec:    intValue(r.RetryBackoffSec, 0),
		TimeoutSec:         r.TimeoutSec,
		DedupKeyTemplate:   trimOptionalString(r.DedupKeyTemplate),
		RateLimitPerMinute: r.RateLimitPerMinute,
		IsActive:           boolValue(r.IsActive, true),
	}, nil
}

func (r updateDefinitionRequest) validate(id string) (service.UpdateDefinitionInput, validationErrors) {
	errs := validationErrors{}

	name := strings.TrimSpace(r.Name)
	if name == "" {
		errs.Add("name", "is required")
	}

	payload, err := normalizeJSONObject(r.Payload, true)
	if err != nil {
		errs.Add("payload", err.Error())
	}

	if value := intValue(r.MaxRetries, 0); value < 0 {
		errs.Add("max_retries", "must be zero or greater")
	}

	if value := intValue(r.RetryBackoffSec, 0); value < 0 {
		errs.Add("retry_backoff_sec", "must be zero or greater")
	}

	if r.TimeoutSec != nil && *r.TimeoutSec <= 0 {
		errs.Add("timeout_sec", "must be greater than zero")
	}

	if r.RateLimitPerMinute != nil && *r.RateLimitPerMinute <= 0 {
		errs.Add("rate_limit_per_minute", "must be greater than zero")
	}

	if cronExpression := trimOptionalString(r.CronExpression); cronExpression != nil {
		if _, err := schedule.ParseCron(*cronExpression); err != nil {
			errs.Add("cron_expression", "must be a valid standard cron expression")
		}
	}

	if len(errs) == 0 {
		if err := domain.ValidateDedupKeyTemplate(domain.JobDefinition{
			ID:               id,
			Name:             name,
			JobType:          domain.JobTypeNoop,
			Payload:          payload,
			DedupKeyTemplate: trimOptionalString(r.DedupKeyTemplate),
		}, payload); err != nil {
			errs.Add("dedup_key_template", err.Error())
		}
	}

	if r.IsActive == nil {
		errs.Add("is_active", "is required")
	}

	if r.MaxRetries == nil {
		errs.Add("max_retries", "is required")
	}

	if r.RetryBackoffSec == nil {
		errs.Add("retry_backoff_sec", "is required")
	}

	if len(errs) > 0 {
		return service.UpdateDefinitionInput{}, errs
	}

	return service.UpdateDefinitionInput{
		ID:                 id,
		Name:               name,
		Payload:            payload,
		CronExpression:     trimOptionalString(r.CronExpression),
		MaxRetries:         intValue(r.MaxRetries, 0),
		RetryBackoffSec:    intValue(r.RetryBackoffSec, 0),
		TimeoutSec:         r.TimeoutSec,
		DedupKeyTemplate:   trimOptionalString(r.DedupKeyTemplate),
		RateLimitPerMinute: r.RateLimitPerMinute,
		IsActive:           boolValue(r.IsActive, true),
	}, nil
}

func (r createJobRequest) validate() (service.CreateManualJobInput, validationErrors) {
	errs := validationErrors{}

	definitionID, err := parseUUID(r.JobDefinitionID)
	if err != nil {
		errs.Add("job_definition_id", "must be a valid UUID")
	}

	payloadOverride, err := normalizeJSONObject(r.PayloadOverride, false)
	if err != nil {
		errs.Add("payload_override", err.Error())
	}

	if len(errs) > 0 {
		return service.CreateManualJobInput{}, errs
	}

	return service.CreateManualJobInput{
		JobDefinitionID: definitionID,
		PayloadOverride: payloadOverride,
	}, nil
}

func (r setDefinitionDependenciesRequest) validate(childDefinitionID string) (service.SetDefinitionDependenciesInput, validationErrors) {
	errs := validationErrors{}
	parentDefinitionIDs := make([]string, 0, len(r.ParentDefinitionIDs))

	for idx, rawID := range r.ParentDefinitionIDs {
		parsed, err := parseUUID(rawID)
		if err != nil {
			errs.Add(fmt.Sprintf("parent_definition_ids[%d]", idx), "must be a valid UUID")
			continue
		}

		parentDefinitionIDs = append(parentDefinitionIDs, parsed)
	}

	if len(errs) > 0 {
		return service.SetDefinitionDependenciesInput{}, errs
	}

	return service.SetDefinitionDependenciesInput{
		JobDefinitionID:     childDefinitionID,
		ParentDefinitionIDs: parentDefinitionIDs,
	}, nil
}

func parseListJobsInput(statusRaw, definitionIDRaw, executionGroupIDRaw, limitRaw, offsetRaw string) (service.ListJobsInput, validationErrors) {
	errs := validationErrors{}

	var status *domain.JobInstanceStatus
	if strings.TrimSpace(statusRaw) != "" {
		value := domain.JobInstanceStatus(strings.TrimSpace(statusRaw))
		if !value.IsValid() {
			errs.Add("status", "must be a valid job status")
		} else {
			status = &value
		}
	}

	var definitionID *string
	if strings.TrimSpace(definitionIDRaw) != "" {
		parsed, err := parseUUID(definitionIDRaw)
		if err != nil {
			errs.Add("definition_id", "must be a valid UUID")
		} else {
			definitionID = &parsed
		}
	}

	var executionGroupID *string
	if strings.TrimSpace(executionGroupIDRaw) != "" {
		parsed, err := parseUUID(executionGroupIDRaw)
		if err != nil {
			errs.Add("execution_group_id", "must be a valid UUID")
		} else {
			executionGroupID = &parsed
		}
	}

	limit := defaultListLimit
	if strings.TrimSpace(limitRaw) != "" {
		value, err := parsePositiveInt(limitRaw)
		if err != nil {
			errs.Add("limit", "must be a positive integer")
		} else if value > maxListLimit {
			errs.Add("limit", fmt.Sprintf("must be less than or equal to %d", maxListLimit))
		} else {
			limit = value
		}
	}

	offset := 0
	if strings.TrimSpace(offsetRaw) != "" {
		value, err := parseNonNegativeInt(offsetRaw)
		if err != nil {
			errs.Add("offset", "must be zero or greater")
		} else {
			offset = value
		}
	}

	if len(errs) > 0 {
		return service.ListJobsInput{}, errs
	}

	return service.ListJobsInput{
		Status:           status,
		DefinitionID:     definitionID,
		ExecutionGroupID: executionGroupID,
		Limit:            limit,
		Offset:           offset,
	}, nil
}

func parseListDefinitionsInput(isActiveRaw, rootOnlyRaw, limitRaw, offsetRaw string) (service.ListDefinitionsInput, validationErrors) {
	errs := validationErrors{}

	var isActive *bool
	if strings.TrimSpace(isActiveRaw) != "" {
		value, err := parseBool(isActiveRaw)
		if err != nil {
			errs.Add("is_active", "must be a boolean")
		} else {
			isActive = &value
		}
	}

	rootOnly := false
	if strings.TrimSpace(rootOnlyRaw) != "" {
		value, err := parseBool(rootOnlyRaw)
		if err != nil {
			errs.Add("root_only", "must be a boolean")
		} else {
			rootOnly = value
		}
	}

	limit := defaultListLimit
	if strings.TrimSpace(limitRaw) != "" {
		value, err := parsePositiveInt(limitRaw)
		if err != nil {
			errs.Add("limit", "must be a positive integer")
		} else if value > maxListLimit {
			errs.Add("limit", fmt.Sprintf("must be less than or equal to %d", maxListLimit))
		} else {
			limit = value
		}
	}

	offset := 0
	if strings.TrimSpace(offsetRaw) != "" {
		value, err := parseNonNegativeInt(offsetRaw)
		if err != nil {
			errs.Add("offset", "must be zero or greater")
		} else {
			offset = value
		}
	}

	if len(errs) > 0 {
		return service.ListDefinitionsInput{}, errs
	}

	return service.ListDefinitionsInput{
		IsActive: isActive,
		RootOnly: rootOnly,
		Limit:    limit,
		Offset:   offset,
	}, nil
}

func parseListExecutionGroupsInput(rootDefinitionIDRaw, rootStatusRaw, limitRaw, offsetRaw string) (service.ListExecutionGroupsInput, validationErrors) {
	errs := validationErrors{}

	var rootDefinitionID *string
	if strings.TrimSpace(rootDefinitionIDRaw) != "" {
		parsed, err := parseUUID(rootDefinitionIDRaw)
		if err != nil {
			errs.Add("root_definition_id", "must be a valid UUID")
		} else {
			rootDefinitionID = &parsed
		}
	}

	var rootStatus *domain.JobInstanceStatus
	if strings.TrimSpace(rootStatusRaw) != "" {
		value := domain.JobInstanceStatus(strings.TrimSpace(rootStatusRaw))
		if !value.IsValid() {
			errs.Add("root_status", "must be a valid job status")
		} else {
			rootStatus = &value
		}
	}

	limit := defaultListLimit
	if strings.TrimSpace(limitRaw) != "" {
		value, err := parsePositiveInt(limitRaw)
		if err != nil {
			errs.Add("limit", "must be a positive integer")
		} else if value > maxListLimit {
			errs.Add("limit", fmt.Sprintf("must be less than or equal to %d", maxListLimit))
		} else {
			limit = value
		}
	}

	offset := 0
	if strings.TrimSpace(offsetRaw) != "" {
		value, err := parseNonNegativeInt(offsetRaw)
		if err != nil {
			errs.Add("offset", "must be zero or greater")
		} else {
			offset = value
		}
	}

	if len(errs) > 0 {
		return service.ListExecutionGroupsInput{}, errs
	}

	return service.ListExecutionGroupsInput{
		RootDefinitionID: rootDefinitionID,
		RootStatus:       rootStatus,
		Limit:            limit,
		Offset:           offset,
	}, nil
}

func parseListOutboxInput(statusRaw, topicRaw, eventTypeRaw, aggregateIDRaw, limitRaw, offsetRaw string) (service.ListOutboxInput, validationErrors) {
	errs := validationErrors{}

	var status *string
	if strings.TrimSpace(statusRaw) != "" {
		value := strings.TrimSpace(statusRaw)
		if !domain.OutboxStatus(value).IsValid() {
			errs.Add("status", "must be a valid outbox status")
		} else {
			status = &value
		}
	}

	var aggregateID *string
	if strings.TrimSpace(aggregateIDRaw) != "" {
		parsed, err := parseUUID(aggregateIDRaw)
		if err != nil {
			errs.Add("aggregate_id", "must be a valid UUID")
		} else {
			aggregateID = &parsed
		}
	}

	topic := trimOptionalString(&topicRaw)
	eventType := trimOptionalString(&eventTypeRaw)

	limit := defaultListLimit
	if strings.TrimSpace(limitRaw) != "" {
		value, err := parsePositiveInt(limitRaw)
		if err != nil {
			errs.Add("limit", "must be a positive integer")
		} else if value > maxListLimit {
			errs.Add("limit", fmt.Sprintf("must be less than or equal to %d", maxListLimit))
		} else {
			limit = value
		}
	}

	offset := 0
	if strings.TrimSpace(offsetRaw) != "" {
		value, err := parseNonNegativeInt(offsetRaw)
		if err != nil {
			errs.Add("offset", "must be zero or greater")
		} else {
			offset = value
		}
	}

	if len(errs) > 0 {
		return service.ListOutboxInput{}, errs
	}

	return service.ListOutboxInput{
		Status:      status,
		Topic:       topic,
		EventType:   eventType,
		AggregateID: aggregateID,
		Limit:       limit,
		Offset:      offset,
	}, nil
}

func parseDebugLimit(limitRaw string) (int, validationErrors) {
	errs := validationErrors{}

	limit := defaultListLimit
	if strings.TrimSpace(limitRaw) != "" {
		value, err := parsePositiveInt(limitRaw)
		if err != nil {
			errs.Add("limit", "must be a positive integer")
		} else if value > maxListLimit {
			errs.Add("limit", fmt.Sprintf("must be less than or equal to %d", maxListLimit))
		} else {
			limit = value
		}
	}

	if len(errs) > 0 {
		return 0, errs
	}

	return limit, nil
}

func toDefinitionResponse(definition domain.JobDefinition) definitionResponse {
	return definitionResponse{
		ID:                 definition.ID,
		Name:               definition.Name,
		JobType:            string(definition.JobType),
		Payload:            definition.Payload,
		CronExpression:     definition.CronExpression,
		MaxRetries:         definition.MaxRetries,
		RetryBackoffSec:    definition.RetryBackoffSec,
		TimeoutSec:         definition.TimeoutSec,
		DedupKeyTemplate:   definition.DedupKeyTemplate,
		RateLimitPerMinute: definition.RateLimitPerMinute,
		IsActive:           definition.IsActive,
		LastScheduledAt:    definition.LastScheduledAt,
		NextRunAt:          definition.NextRunAt,
		CreatedAt:          definition.CreatedAt,
		UpdatedAt:          definition.UpdatedAt,
	}
}

func toJobResponse(instance domain.JobInstance) jobResponse {
	return jobResponse{
		ID:                instance.ID,
		JobDefinitionID:   instance.JobDefinitionID,
		ExecutionGroupID:  instance.ExecutionGroupID,
		Status:            string(instance.Status),
		TriggerSource:     string(instance.TriggerSource),
		ScheduledAt:       instance.ScheduledAt,
		AvailableAt:       instance.AvailableAt,
		StartedAt:         instance.StartedAt,
		FinishedAt:        instance.FinishedAt,
		HeartbeatAt:       instance.HeartbeatAt,
		Attempt:           instance.Attempt,
		MaxAttempts:       instance.MaxAttempts,
		Payload:           instance.Payload,
		Result:            instance.Result,
		Metadata:          instance.Metadata,
		ErrorMessage:      instance.ErrorMessage,
		CancelRequestedAt: instance.CancelRequestedAt,
		CancelledAt:       instance.CancelledAt,
		CreatedAt:         instance.CreatedAt,
		UpdatedAt:         instance.UpdatedAt,
	}
}

func toOutboxResponse(message domain.OutboxMessage) outboxResponse {
	return outboxResponse{
		ID:            message.ID,
		AggregateType: message.AggregateType,
		AggregateID:   message.AggregateID,
		EventType:     string(message.EventType),
		Topic:         message.Topic,
		MessageKey:    message.MessageKey,
		Headers:       message.Headers,
		Payload:       message.Payload,
		Metadata:      message.Metadata,
		Status:        string(message.Status),
		Attempts:      message.Attempts,
		PublishAfter:  message.PublishAfter,
		PublishedAt:   message.PublishedAt,
		ErrorMessage:  message.ErrorMessage,
		ClaimedAt:     message.ClaimedAt,
		ClaimedBy:     message.ClaimedBy,
		CreatedAt:     message.CreatedAt,
		UpdatedAt:     message.UpdatedAt,
	}
}

func toExecutionGroupResponse(group service.ExecutionGroupSummary) executionGroupResponse {
	return executionGroupResponse{
		ExecutionGroupID:  group.ExecutionGroupID,
		RootDefinitionID:  group.RootDefinitionID,
		RootJobInstanceID: group.RootJobInstanceID,
		RootJobStatus:     group.RootJobStatus,
		CreatedAt:         group.CreatedAt,
		ScheduledAt:       group.ScheduledAt,
		TotalJobs:         group.TotalJobs,
		TerminalJobs:      group.TerminalJobs,
		BlockedJobs:       group.BlockedJobs,
		StatusCounts:      group.StatusCounts,
	}
}

func toDefinitionGraphResponse(graph service.DefinitionGraphResult) definitionGraphResponse {
	parentIDs := make(map[string][]string)
	childIDs := make(map[string][]string)
	for _, edge := range graph.Edges {
		parentIDs[edge.JobDefinitionID] = append(parentIDs[edge.JobDefinitionID], edge.DependsOnJobDefinitionID)
		childIDs[edge.DependsOnJobDefinitionID] = append(childIDs[edge.DependsOnJobDefinitionID], edge.JobDefinitionID)
	}

	nodes := make([]definitionGraphNodeResponse, 0, len(graph.Nodes))
	for _, node := range graph.Nodes {
		nodes = append(nodes, definitionGraphNodeResponse{
			ID:             node.Definition.ID,
			Name:           node.Definition.Name,
			JobType:        string(node.Definition.JobType),
			CronExpression: node.Definition.CronExpression,
			IsActive:       node.Definition.IsActive,
			IsRoot:         node.IsRoot,
			ParentCount:    node.ParentCount,
			ChildCount:     node.ChildCount,
			ParentIDs:      parentIDs[node.Definition.ID],
			ChildIDs:       childIDs[node.Definition.ID],
			CreatedAt:      node.Definition.CreatedAt,
		})
	}

	edges := make([]definitionGraphEdgeResponse, 0, len(graph.Edges))
	for _, edge := range graph.Edges {
		edges = append(edges, definitionGraphEdgeResponse{
			ParentDefinitionID: edge.DependsOnJobDefinitionID,
			ChildDefinitionID:  edge.JobDefinitionID,
		})
	}

	return definitionGraphResponse{
		FocusDefinitionID: graph.FocusDefinitionID,
		Nodes:             nodes,
		Edges:             edges,
	}
}

func toExecutionGroupGraphResponse(graph service.ExecutionGroupGraphResult) executionGroupGraphResponse {
	parentCounts := make(map[string]int)
	childCounts := make(map[string]int)
	parentIDs := make(map[string][]string)
	childIDs := make(map[string][]string)
	for _, edge := range graph.Edges {
		parentCounts[edge.JobInstanceID]++
		childCounts[edge.DependsOnJobInstanceID]++
		parentIDs[edge.JobInstanceID] = append(parentIDs[edge.JobInstanceID], edge.DependsOnJobInstanceID)
		childIDs[edge.DependsOnJobInstanceID] = append(childIDs[edge.DependsOnJobInstanceID], edge.JobInstanceID)
	}

	nodes := make([]executionGroupGraphNodeResponse, 0, len(graph.Nodes))
	for _, node := range graph.Nodes {
		nodes = append(nodes, executionGroupGraphNodeResponse{
			Job:         toJobResponse(node),
			ParentCount: parentCounts[node.ID],
			ChildCount:  childCounts[node.ID],
			ParentIDs:   parentIDs[node.ID],
			ChildIDs:    childIDs[node.ID],
		})
	}

	edges := make([]executionGroupGraphEdgeResponse, 0, len(graph.Edges))
	for _, edge := range graph.Edges {
		edges = append(edges, executionGroupGraphEdgeResponse{
			ParentJobInstanceID: edge.DependsOnJobInstanceID,
			ChildJobInstanceID:  edge.JobInstanceID,
			Status:              edge.Status,
		})
	}

	return executionGroupGraphResponse{
		ExecutionGroup: toExecutionGroupResponse(graph.ExecutionGroup),
		Nodes:          nodes,
		Edges:          edges,
	}
}

func normalizeJSONObject(raw json.RawMessage, allowEmpty bool) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		if allowEmpty {
			return json.RawMessage(`{}`), nil
		}

		return nil, nil
	}

	if bytes.Equal(trimmed, []byte("null")) {
		return nil, fmt.Errorf("must be a JSON object")
	}

	var object map[string]any
	if err := json.Unmarshal(trimmed, &object); err != nil {
		return nil, fmt.Errorf("must be a valid JSON object")
	}

	normalized, err := json.Marshal(object)
	if err != nil {
		return nil, fmt.Errorf("must be a valid JSON object")
	}

	return normalized, nil
}

func parseUUID(raw string) (string, error) {
	var id pgtype.UUID
	if err := id.Scan(strings.TrimSpace(raw)); err != nil {
		return "", err
	}

	if !id.Valid {
		return "", fmt.Errorf("invalid uuid")
	}

	return id.String(), nil
}

func intValue(value *int, defaultValue int) int {
	if value == nil {
		return defaultValue
	}

	return *value
}

func boolValue(value *bool, defaultValue bool) bool {
	if value == nil {
		return defaultValue
	}

	return *value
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

func parsePositiveInt(raw string) (int, error) {
	value, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return 0, err
	}

	if value <= 0 {
		return 0, fmt.Errorf("must be positive")
	}

	return value, nil
}

func parseNonNegativeInt(raw string) (int, error) {
	value, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return 0, err
	}

	if value < 0 {
		return 0, fmt.Errorf("must be non-negative")
	}

	return value, nil
}

func parseBool(raw string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes":
		return true, nil
	case "0", "false", "no":
		return false, nil
	default:
		return false, fmt.Errorf("must be boolean")
	}
}
