package api

import (
	"net/http"

	"github.com/go-chi/chi/v5"
)

func (s *server) handleListExecutionGroups(w http.ResponseWriter, r *http.Request) {
	input, errs := parseListExecutionGroupsInput(
		r.URL.Query().Get("root_definition_id"),
		r.URL.Query().Get("root_status"),
		r.URL.Query().Get("limit"),
		r.URL.Query().Get("offset"),
	)
	if len(errs) > 0 {
		writeValidationError(w, errs)
		return
	}

	result, err := s.execGroups.List(r.Context(), input)
	if err != nil {
		s.log.Error("list execution groups failed", "error", err)
		writeMappedError(w, err)
		return
	}

	items := make([]executionGroupResponse, 0, len(result.Items))
	for _, item := range result.Items {
		items = append(items, toExecutionGroupResponse(item))
	}

	writeData(w, http.StatusOK, listExecutionGroupsResponse{
		Items:  items,
		Limit:  result.Limit,
		Offset: result.Offset,
	})
}

func (s *server) handleGetExecutionGroup(w http.ResponseWriter, r *http.Request) {
	executionGroupID, err := parseUUID(chi.URLParam(r, "id"))
	if err != nil {
		writeValidationError(w, validationErrors{
			"id": "must be a valid UUID",
		})
		return
	}

	group, err := s.execGroups.Get(r.Context(), executionGroupID)
	if err != nil {
		s.log.Error("get execution group failed", "error", err, "execution_group_id", executionGroupID)
		writeMappedError(w, err)
		return
	}

	writeData(w, http.StatusOK, toExecutionGroupResponse(group))
}

func (s *server) handleListExecutionGroupJobs(w http.ResponseWriter, r *http.Request) {
	executionGroupID, err := parseUUID(chi.URLParam(r, "id"))
	if err != nil {
		writeValidationError(w, validationErrors{
			"id": "must be a valid UUID",
		})
		return
	}

	input, errs := parseListExecutionGroupsInput(
		"",
		"",
		r.URL.Query().Get("limit"),
		r.URL.Query().Get("offset"),
	)
	if len(errs) > 0 {
		writeValidationError(w, errs)
		return
	}

	result, err := s.execGroups.ListJobs(r.Context(), executionGroupID, input.Limit, input.Offset)
	if err != nil {
		s.log.Error("list execution group jobs failed", "error", err, "execution_group_id", executionGroupID)
		writeMappedError(w, err)
		return
	}

	items := make([]jobResponse, 0, len(result.Items))
	for _, item := range result.Items {
		items = append(items, toJobResponse(item))
	}

	writeData(w, http.StatusOK, executionGroupJobsResponse{
		ExecutionGroup: toExecutionGroupResponse(result.ExecutionGroup),
		Items:          items,
		Limit:          result.Limit,
		Offset:         result.Offset,
	})
}
