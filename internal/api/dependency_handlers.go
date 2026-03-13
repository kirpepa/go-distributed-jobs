package api

import (
	"net/http"

	"github.com/go-chi/chi/v5"
)

func (s *server) handleSetDefinitionDependencies(w http.ResponseWriter, r *http.Request) {
	childDefinitionID, err := parseUUID(chi.URLParam(r, "id"))
	if err != nil {
		writeValidationError(w, validationErrors{
			"id": "must be a valid UUID",
		})
		return
	}

	var request setDefinitionDependenciesRequest
	if err := decodeJSON(r, &request); err != nil {
		writeDecodeError(w, err)
		return
	}

	input, errs := request.validate(childDefinitionID)
	if len(errs) > 0 {
		writeValidationError(w, errs)
		return
	}

	parentDefinitionIDs, err := s.dag.SetDefinitionDependencies(r.Context(), input)
	if err != nil {
		s.log.Error("set definition dependencies failed", "error", err, "job_definition_id", childDefinitionID)
		writeMappedError(w, err)
		return
	}

	writeData(w, http.StatusOK, definitionDependenciesResponse{
		JobDefinitionID:     childDefinitionID,
		ParentDefinitionIDs: parentDefinitionIDs,
	})
}

func (s *server) handleGetDefinitionDependencies(w http.ResponseWriter, r *http.Request) {
	childDefinitionID, err := parseUUID(chi.URLParam(r, "id"))
	if err != nil {
		writeValidationError(w, validationErrors{
			"id": "must be a valid UUID",
		})
		return
	}

	parentDefinitionIDs, err := s.dag.ListDefinitionDependencies(r.Context(), childDefinitionID)
	if err != nil {
		s.log.Error("get definition dependencies failed", "error", err, "job_definition_id", childDefinitionID)
		writeMappedError(w, err)
		return
	}

	writeData(w, http.StatusOK, definitionDependenciesResponse{
		JobDefinitionID:     childDefinitionID,
		ParentDefinitionIDs: parentDefinitionIDs,
	})
}
