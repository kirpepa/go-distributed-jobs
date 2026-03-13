package api

import (
	"net/http"

	"github.com/go-chi/chi/v5"
)

func (s *server) handleListDefinitions(w http.ResponseWriter, r *http.Request) {
	input, errs := parseListDefinitionsInput(
		r.URL.Query().Get("is_active"),
		r.URL.Query().Get("root_only"),
		r.URL.Query().Get("limit"),
		r.URL.Query().Get("offset"),
	)
	if len(errs) > 0 {
		writeValidationError(w, errs)
		return
	}

	result, err := s.definitions.List(r.Context(), input)
	if err != nil {
		s.log.Error("list definitions failed", "error", err)
		writeMappedError(w, err)
		return
	}

	items := make([]definitionResponse, 0, len(result.Items))
	for _, item := range result.Items {
		items = append(items, toDefinitionResponse(item))
	}

	writeData(w, http.StatusOK, definitionListResponse{
		Items:  items,
		Limit:  result.Limit,
		Offset: result.Offset,
	})
}

func (s *server) handleUpdateDefinition(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUID(chi.URLParam(r, "id"))
	if err != nil {
		writeValidationError(w, validationErrors{
			"id": "must be a valid UUID",
		})
		return
	}

	var request updateDefinitionRequest
	if err := decodeJSON(r, &request); err != nil {
		writeDecodeError(w, err)
		return
	}

	input, errs := request.validate(id)
	if len(errs) > 0 {
		writeValidationError(w, errs)
		return
	}

	definition, err := s.definitions.Update(r.Context(), input)
	if err != nil {
		s.log.Error("update definition failed", "error", err, "job_definition_id", id)
		writeMappedError(w, err)
		return
	}

	writeData(w, http.StatusOK, toDefinitionResponse(definition))
}
