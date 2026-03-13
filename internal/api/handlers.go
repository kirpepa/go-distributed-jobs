package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/replace-me/go-distributed-jobs/internal/app"
	"github.com/replace-me/go-distributed-jobs/internal/config"
	obsmetrics "github.com/replace-me/go-distributed-jobs/internal/metrics"
	"github.com/replace-me/go-distributed-jobs/internal/service"
)

type server struct {
	cfg         config.Config
	log         *slog.Logger
	deps        *app.Dependencies
	metrics     *obsmetrics.Metrics
	definitions *service.DefinitionsService
	dag         *service.DAGService
	jobs        *service.JobsService
	execGroups  *service.ExecutionGroupsService
	debug       *service.DebugService
}

func newServer(cfg config.Config, log *slog.Logger, deps *app.Dependencies, metrics *obsmetrics.Metrics) *server {
	return &server{
		cfg:         cfg,
		log:         log,
		deps:        deps,
		metrics:     metrics,
		definitions: service.NewDefinitionsService(deps.Postgres),
		dag:         service.NewDAGService(deps.Postgres, cfg.Kafka.JobsTopic, cfg.ServiceName, metrics),
		jobs:        service.NewJobsService(deps.Postgres, cfg.Kafka.JobsTopic, cfg.ServiceName, metrics),
		execGroups:  service.NewExecutionGroupsService(deps.Postgres),
		debug:       service.NewDebugService(deps.Postgres, deps.Redis, cfg),
	}
}

func (s *server) routes() http.Handler {
	router := chi.NewRouter()
	router.Use(requestLogger(s.log))

	router.Get("/health/live", s.handleLive)
	router.Get("/health/ready", s.handleReady)
	if s.cfg.Metrics.Enabled {
		router.Handle("/metrics", s.metricsHandler())
	}

	router.Get("/definitions", s.handleListDefinitions)
	router.Post("/definitions", s.handleCreateDefinition)
	router.Get("/definitions/{id}", s.handleGetDefinition)
	router.Put("/definitions/{id}", s.handleUpdateDefinition)
	router.Get("/execution-groups", s.handleListExecutionGroups)
	router.Get("/execution-groups/{id}", s.handleGetExecutionGroup)
	router.Get("/execution-groups/{id}/jobs", s.handleListExecutionGroupJobs)
	router.Post("/definitions/{id}/dependencies", s.handleSetDefinitionDependencies)
	router.Put("/definitions/{id}/dependencies", s.handleSetDefinitionDependencies)
	router.Get("/definitions/{id}/dependencies", s.handleGetDefinitionDependencies)
	router.Post("/jobs", s.handleCreateJob)
	router.Get("/jobs/{id}", s.handleGetJob)
	router.Post("/jobs/{id}/cancel", s.handleCancelJob)
	router.Get("/jobs", s.handleListJobs)

	if s.cfg.DebugEndpoints {
		router.Get("/debug/outbox", s.handleDebugOutbox)
		router.Get("/debug/jobs/stuck", s.handleDebugStuckJobs)
		router.Get("/debug/scheduler/leader", s.handleDebugSchedulerLeader)
		router.Get("/debug/jobs/summary", s.handleDebugJobsSummary)
		router.Get("/debug/system/summary", s.handleDebugSystemSummary)
		router.Get("/debug/executors", s.handleDebugExecutors)
		router.Get("/debug/definitions/{id}/dag", s.handleDebugDefinitionDAG)
		router.Get("/debug/execution-groups/{id}/graph", s.handleDebugExecutionGroupGraph)
	}

	return router
}

func (s *server) metricsHandler() http.Handler {
	handler := s.metrics.Handler()

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.refreshMetricsSnapshot(r.Context())
		handler.ServeHTTP(w, r)
	})
}

func (s *server) handleLive(w http.ResponseWriter, _ *http.Request) {
	writeData(w, http.StatusOK, map[string]any{
		"status":    healthCheckStatus,
		"service":   s.cfg.ServiceName,
		"timestamp": nowUTC(),
	})
}

func (s *server) handleReady(w http.ResponseWriter, r *http.Request) {
	report := s.deps.Readiness(r.Context())

	statusCode := http.StatusOK
	status := readyStatus
	if !report.Ready {
		statusCode = http.StatusServiceUnavailable
		status = notReadyStatus
	}

	writeData(w, statusCode, map[string]any{
		"status":    status,
		"service":   s.cfg.ServiceName,
		"timestamp": nowUTC(),
		"checks":    report.Checks,
	})
}

func (s *server) handleCreateDefinition(w http.ResponseWriter, r *http.Request) {
	var request createDefinitionRequest
	if err := decodeJSON(r, &request); err != nil {
		writeDecodeError(w, err)
		return
	}

	input, errs := request.validate()
	if len(errs) > 0 {
		writeValidationError(w, errs)
		return
	}

	definition, err := s.definitions.Create(r.Context(), input)
	if err != nil {
		s.log.Error("create definition failed", "error", err)
		writeMappedError(w, err)
		return
	}

	writeData(w, http.StatusCreated, toDefinitionResponse(definition))
}

func (s *server) handleGetDefinition(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUID(chi.URLParam(r, "id"))
	if err != nil {
		writeValidationError(w, validationErrors{
			"id": "must be a valid UUID",
		})
		return
	}

	definition, err := s.definitions.GetByID(r.Context(), id)
	if err != nil {
		s.log.Error("get definition failed", "error", err, "definition_id", id)
		writeMappedError(w, err)
		return
	}

	writeData(w, http.StatusOK, toDefinitionResponse(definition))
}

func (s *server) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	var request createJobRequest
	if err := decodeJSON(r, &request); err != nil {
		writeDecodeError(w, err)
		return
	}

	input, errs := request.validate()
	if len(errs) > 0 {
		writeValidationError(w, errs)
		return
	}

	instance, err := s.jobs.CreateManual(r.Context(), input)
	if err != nil {
		s.log.Error("create manual job failed", "error", err, "job_definition_id", input.JobDefinitionID)
		writeMappedError(w, err)
		return
	}

	writeData(w, http.StatusCreated, toJobResponse(instance))
}

func (s *server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUID(chi.URLParam(r, "id"))
	if err != nil {
		writeValidationError(w, validationErrors{
			"id": "must be a valid UUID",
		})
		return
	}

	instance, err := s.jobs.GetByID(r.Context(), id)
	if err != nil {
		s.log.Error("get job failed", "error", err, "job_id", id)
		writeMappedError(w, err)
		return
	}

	writeData(w, http.StatusOK, toJobResponse(instance))
}

func (s *server) handleCancelJob(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUID(chi.URLParam(r, "id"))
	if err != nil {
		writeValidationError(w, validationErrors{
			"id": "must be a valid UUID",
		})
		return
	}

	instance, err := s.jobs.Cancel(r.Context(), id)
	if err != nil {
		s.log.Error("cancel job failed", "error", err, "job_id", id)
		writeMappedError(w, err)
		return
	}

	writeData(w, http.StatusOK, toJobResponse(instance))
}

func (s *server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	input, errs := parseListJobsInput(
		r.URL.Query().Get("status"),
		r.URL.Query().Get("definition_id"),
		r.URL.Query().Get("execution_group_id"),
		r.URL.Query().Get("limit"),
		r.URL.Query().Get("offset"),
	)
	if len(errs) > 0 {
		writeValidationError(w, errs)
		return
	}

	result, err := s.jobs.List(r.Context(), input)
	if err != nil {
		s.log.Error("list jobs failed", "error", err)
		writeMappedError(w, err)
		return
	}

	items := make([]jobResponse, 0, len(result.Items))
	for _, item := range result.Items {
		items = append(items, toJobResponse(item))
	}

	writeData(w, http.StatusOK, listJobsResponse{
		Items:  items,
		Limit:  result.Limit,
		Offset: result.Offset,
	})
}

func decodeJSON(r *http.Request, dst any) error {
	defer r.Body.Close()

	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil {
		return fmt.Errorf("read request body: %w", err)
	}

	if len(body) > maxBodyBytes {
		return fmt.Errorf("request body must be at most %d bytes", maxBodyBytes)
	}

	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(dst); err != nil {
		if err == io.EOF {
			return fmt.Errorf("request body must not be empty")
		}

		return fmt.Errorf("decode request body: %w", err)
	}

	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return fmt.Errorf("request body must contain a single JSON object")
	}

	return nil
}
