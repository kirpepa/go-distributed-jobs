package api

import (
	"context"
	"net/http"

	"github.com/go-chi/chi/v5"
)

func (s *server) handleDebugOutbox(w http.ResponseWriter, r *http.Request) {
	input, errs := parseListOutboxInput(
		r.URL.Query().Get("status"),
		r.URL.Query().Get("topic"),
		r.URL.Query().Get("event_type"),
		r.URL.Query().Get("aggregate_id"),
		r.URL.Query().Get("limit"),
		r.URL.Query().Get("offset"),
	)
	if len(errs) > 0 {
		writeValidationError(w, errs)
		return
	}

	result, err := s.debug.ListOutbox(r.Context(), input)
	if err != nil {
		s.log.Error("list debug outbox failed", "error", err)
		writeMappedError(w, err)
		return
	}

	items := make([]outboxResponse, 0, len(result.Items))
	for _, item := range result.Items {
		items = append(items, toOutboxResponse(item))
	}

	writeData(w, http.StatusOK, listOutboxResponse{
		Items:        items,
		Limit:        result.Limit,
		Offset:       result.Offset,
		StatusCounts: result.StatusCounts,
	})
}

func (s *server) handleDebugStuckJobs(w http.ResponseWriter, r *http.Request) {
	limit, errs := parseDebugLimit(r.URL.Query().Get("limit"))
	if len(errs) > 0 {
		writeValidationError(w, errs)
		return
	}

	items, err := s.debug.ListStuckJobs(r.Context(), limit)
	if err != nil {
		s.log.Error("list stuck jobs failed", "error", err)
		writeMappedError(w, err)
		return
	}

	result := make([]jobResponse, 0, len(items))
	for _, item := range items {
		result = append(result, toJobResponse(item))
	}

	writeData(w, http.StatusOK, map[string]any{
		"items":       result,
		"limit":       limit,
		"observed_at": nowUTC(),
	})
}

func (s *server) handleDebugSchedulerLeader(w http.ResponseWriter, r *http.Request) {
	snapshot, err := s.debug.SchedulerLeader(r.Context())
	if err != nil {
		s.log.Error("get scheduler leader snapshot failed", "error", err)
		writeMappedError(w, err)
		return
	}

	writeData(w, http.StatusOK, snapshot)
}

func (s *server) handleDebugJobsSummary(w http.ResponseWriter, r *http.Request) {
	summary, err := s.debug.JobsSummary(r.Context())
	if err != nil {
		s.log.Error("get jobs summary failed", "error", err)
		writeMappedError(w, err)
		return
	}

	writeData(w, http.StatusOK, summary)
}

func (s *server) handleDebugSystemSummary(w http.ResponseWriter, r *http.Request) {
	summary, err := s.debug.SystemSummary(r.Context())
	if err != nil {
		s.log.Error("get system summary failed", "error", err)
		writeMappedError(w, err)
		return
	}

	writeData(w, http.StatusOK, summary)
}

func (s *server) handleDebugExecutors(w http.ResponseWriter, _ *http.Request) {
	writeData(w, http.StatusOK, map[string]any{
		"items": []map[string]any{
			{
				"type":        "noop",
				"description": "Succeeds immediately and returns a minimal result payload.",
				"payload": map[string]any{
					"type": "object",
				},
			},
			{
				"type":        "echo",
				"description": "Returns the input payload in the result for transport/runtime demos.",
				"payload": map[string]any{
					"type": "object",
				},
			},
			{
				"type":        "http_call",
				"description": "Executes an outbound HTTP request for demo/dev use.",
				"payload": map[string]any{
					"required": []string{"url"},
					"optional": []string{"method", "headers", "body", "timeout_sec"},
				},
				"notes": []string{
					"Only http and https URLs are allowed.",
					"2xx responses succeed, 5xx responses are retryable, 4xx responses are permanent failures.",
					"Response body is previewed and truncated by configured byte limit.",
				},
			},
		},
		"observed_at": nowUTC(),
	})
}

func (s *server) handleDebugDefinitionDAG(w http.ResponseWriter, r *http.Request) {
	definitionID, err := parseUUID(chi.URLParam(r, "id"))
	if err != nil {
		writeValidationError(w, validationErrors{
			"id": "must be a valid UUID",
		})
		return
	}

	graph, err := s.dag.DefinitionGraph(r.Context(), definitionID)
	if err != nil {
		s.log.Error("get definition DAG graph failed", "error", err, "job_definition_id", definitionID)
		writeMappedError(w, err)
		return
	}

	writeData(w, http.StatusOK, toDefinitionGraphResponse(graph))
}

func (s *server) handleDebugExecutionGroupGraph(w http.ResponseWriter, r *http.Request) {
	executionGroupID, err := parseUUID(chi.URLParam(r, "id"))
	if err != nil {
		writeValidationError(w, validationErrors{
			"id": "must be a valid UUID",
		})
		return
	}

	graph, err := s.execGroups.Graph(r.Context(), executionGroupID)
	if err != nil {
		s.log.Error("get execution group graph failed", "error", err, "execution_group_id", executionGroupID)
		writeMappedError(w, err)
		return
	}

	writeData(w, http.StatusOK, toExecutionGroupGraphResponse(graph))
}

func (s *server) refreshMetricsSnapshot(ctx context.Context) {
	if s.metrics == nil {
		return
	}

	if count, err := s.debug.OutboxPendingCount(ctx); err == nil {
		s.metrics.SetOutboxPendingCount(count)
	} else {
		s.log.Debug("refresh outbox pending gauge failed", "error", err)
	}

	if count, err := s.debug.StuckJobsCount(ctx); err == nil {
		s.metrics.SetStuckJobsCount(count)
	} else {
		s.log.Debug("refresh stuck jobs gauge failed", "error", err)
	}
}
