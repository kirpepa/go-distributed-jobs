package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

type validationErrors map[string]string

func (v validationErrors) Add(field, message string) {
	v[field] = message
}

type apiEnvelope struct {
	Data  any       `json:"data,omitempty"`
	Error *apiError `json:"error,omitempty"`
}

type apiError struct {
	Code    string            `json:"code"`
	Message string            `json:"message"`
	Details map[string]string `json:"details,omitempty"`
}

func writeData(w http.ResponseWriter, statusCode int, payload any) {
	writeEnvelope(w, statusCode, apiEnvelope{Data: payload})
}

func writeValidationError(w http.ResponseWriter, details validationErrors) {
	writeEnvelope(w, http.StatusBadRequest, apiEnvelope{
		Error: &apiError{
			Code:    "validation_error",
			Message: "request validation failed",
			Details: details,
		},
	})
}

func writeMappedError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrInvalidCronExpression):
		writeEnvelope(w, http.StatusBadRequest, apiEnvelope{
			Error: &apiError{
				Code:    "validation_error",
				Message: err.Error(),
			},
		})
	case errors.Is(err, domain.ErrInvalidJobPayload), errors.Is(err, domain.ErrInvalidDedupKeyTemplate), errors.Is(err, domain.ErrUnsupportedJobType):
		writeEnvelope(w, http.StatusBadRequest, apiEnvelope{
			Error: &apiError{
				Code:    "validation_error",
				Message: err.Error(),
			},
		})
	case errors.Is(err, domain.ErrDefinitionDependencySelf):
		writeEnvelope(w, http.StatusBadRequest, apiEnvelope{
			Error: &apiError{
				Code:    "validation_error",
				Message: err.Error(),
			},
		})
	case errors.Is(err, domain.ErrJobDefinitionNotFound), errors.Is(err, domain.ErrJobInstanceNotFound), errors.Is(err, domain.ErrExecutionGroupNotFound):
		writeEnvelope(w, http.StatusNotFound, apiEnvelope{
			Error: &apiError{
				Code:    "not_found",
				Message: err.Error(),
			},
		})
	case errors.Is(err, domain.ErrJobDefinitionConflict):
		writeEnvelope(w, http.StatusConflict, apiEnvelope{
			Error: &apiError{
				Code:    "conflict",
				Message: err.Error(),
			},
		})
	case errors.Is(err, domain.ErrJobDefinitionInactive):
		writeEnvelope(w, http.StatusConflict, apiEnvelope{
			Error: &apiError{
				Code:    "inactive_definition",
				Message: err.Error(),
			},
		})
	case errors.Is(err, domain.ErrDefinitionDependencyCycle):
		writeEnvelope(w, http.StatusConflict, apiEnvelope{
			Error: &apiError{
				Code:    "dependency_cycle",
				Message: err.Error(),
			},
		})
	case errors.Is(err, domain.ErrDefinitionDependencyScheduledChild):
		writeEnvelope(w, http.StatusConflict, apiEnvelope{
			Error: &apiError{
				Code:    "scheduled_child_not_allowed",
				Message: err.Error(),
			},
		})
	case errors.Is(err, domain.ErrJobDefinitionManualTriggerRequiresRoot):
		writeEnvelope(w, http.StatusConflict, apiEnvelope{
			Error: &apiError{
				Code:    "manual_root_required",
				Message: err.Error(),
			},
		})
	case errors.Is(err, domain.ErrJobDefinitionDAGRunIncomplete):
		writeEnvelope(w, http.StatusConflict, apiEnvelope{
			Error: &apiError{
				Code:    "dag_run_incomplete",
				Message: err.Error(),
			},
		})
	default:
		writeEnvelope(w, http.StatusInternalServerError, apiEnvelope{
			Error: &apiError{
				Code:    "internal_error",
				Message: "internal server error",
			},
		})
	}
}

func writeDecodeError(w http.ResponseWriter, err error) {
	writeEnvelope(w, http.StatusBadRequest, apiEnvelope{
		Error: &apiError{
			Code:    "invalid_json",
			Message: err.Error(),
		},
	})
}

func writeEnvelope(w http.ResponseWriter, statusCode int, payload apiEnvelope) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)

	if err := json.NewEncoder(w).Encode(payload); err != nil {
		http.Error(w, strconv.Itoa(http.StatusInternalServerError), http.StatusInternalServerError)
	}
}
