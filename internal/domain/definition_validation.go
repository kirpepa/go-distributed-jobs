package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"text/template"
	"time"
)

type HTTPCallPayload struct {
	Method     string            `json:"method"`
	URL        string            `json:"url"`
	Headers    map[string]string `json:"headers"`
	Body       json.RawMessage   `json:"body"`
	TimeoutSec *int              `json:"timeout_sec"`
}

func SupportedJobTypes() []JobType {
	return []JobType{
		JobTypeNoop,
		JobTypeEcho,
		JobTypeHTTPCall,
	}
}

func IsSupportedJobType(jobType JobType) bool {
	switch jobType {
	case JobTypeNoop, JobTypeEcho, JobTypeHTTPCall:
		return true
	default:
		return false
	}
}

func ValidateJobDefinitionPayload(jobType JobType, payload json.RawMessage) error {
	if !IsSupportedJobType(jobType) {
		return fmt.Errorf("%w: %q", ErrUnsupportedJobType, jobType)
	}

	switch jobType {
	case JobTypeNoop, JobTypeEcho:
		return nil
	case JobTypeHTTPCall:
		if _, _, err := DecodeHTTPCallPayload(payload); err != nil {
			return err
		}

		return nil
	default:
		return fmt.Errorf("%w: %q", ErrUnsupportedJobType, jobType)
	}
}

func ValidateDedupKeyTemplate(definition JobDefinition, payload json.RawMessage) error {
	if definition.DedupKeyTemplate == nil {
		return nil
	}

	templateSource := strings.TrimSpace(*definition.DedupKeyTemplate)
	if templateSource == "" {
		return fmt.Errorf("%w: template must not be empty", ErrInvalidDedupKeyTemplate)
	}

	payloadData := make(map[string]any)
	if len(payload) > 0 {
		if err := json.Unmarshal(payload, &payloadData); err != nil {
			return fmt.Errorf("%w: payload must be a valid JSON object", ErrInvalidDedupKeyTemplate)
		}
	}

	tmpl, err := template.New("dedup").
		Option("missingkey=error").
		Parse(templateSource)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidDedupKeyTemplate, err)
	}

	data := map[string]any{
		"definition": map[string]any{
			"id":       defaultString(definition.ID, "00000000-0000-0000-0000-000000000000"),
			"name":     defaultString(definition.Name, "definition"),
			"job_type": string(definition.JobType),
		},
		"instance": map[string]any{
			"id":           "00000000-0000-0000-0000-000000000000",
			"scheduled_at": time.Unix(0, 0).UTC().Format(time.RFC3339),
			"available_at": time.Unix(0, 0).UTC().Format(time.RFC3339),
			"attempt":      0,
		},
		"payload": payloadData,
	}

	var buffer bytes.Buffer
	if err := tmpl.Execute(&buffer, data); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidDedupKeyTemplate, err)
	}

	if strings.TrimSpace(buffer.String()) == "" {
		return fmt.Errorf("%w: template rendered empty key", ErrInvalidDedupKeyTemplate)
	}

	return nil
}

func DecodeHTTPCallPayload(raw json.RawMessage) (HTTPCallPayload, []byte, error) {
	var payload HTTPCallPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return HTTPCallPayload{}, nil, fmt.Errorf("%w: decode http_call payload: %v", ErrInvalidJobPayload, err)
	}

	method := normalizeHTTPMethod(payload.Method)
	if method == "" {
		method = http.MethodGet
	}
	if !isAllowedHTTPMethod(method) {
		return HTTPCallPayload{}, nil, fmt.Errorf("%w: http_call method %q is not allowed", ErrInvalidJobPayload, method)
	}
	payload.Method = method

	if strings.TrimSpace(payload.URL) == "" {
		return HTTPCallPayload{}, nil, fmt.Errorf("%w: http_call url is required", ErrInvalidJobPayload)
	}

	parsedURL, err := url.Parse(payload.URL)
	if err != nil {
		return HTTPCallPayload{}, nil, fmt.Errorf("%w: parse http_call url: %v", ErrInvalidJobPayload, err)
	}
	if parsedURL.Scheme != "http" && parsedURL.Scheme != "https" {
		return HTTPCallPayload{}, nil, fmt.Errorf("%w: http_call supports only http/https urls", ErrInvalidJobPayload)
	}
	if parsedURL.Host == "" {
		return HTTPCallPayload{}, nil, fmt.Errorf("%w: http_call url host is required", ErrInvalidJobPayload)
	}

	for key := range payload.Headers {
		if strings.TrimSpace(key) == "" {
			return HTTPCallPayload{}, nil, fmt.Errorf("%w: http_call header names must not be empty", ErrInvalidJobPayload)
		}
	}

	if payload.TimeoutSec != nil && *payload.TimeoutSec <= 0 {
		return HTTPCallPayload{}, nil, fmt.Errorf("%w: http_call timeout_sec must be greater than zero", ErrInvalidJobPayload)
	}

	bodyBytes := make([]byte, 0)
	if len(payload.Body) > 0 {
		var stringBody string
		if err := json.Unmarshal(payload.Body, &stringBody); err == nil {
			bodyBytes = []byte(stringBody)
		} else {
			bodyBytes = append(bodyBytes, payload.Body...)
		}
	}

	return payload, bodyBytes, nil
}

func normalizeHTTPMethod(method string) string {
	method = strings.ToUpper(strings.TrimSpace(method))
	if method == "" {
		return ""
	}

	return method
}

func isAllowedHTTPMethod(method string) bool {
	switch method {
	case http.MethodGet,
		http.MethodPost,
		http.MethodPut,
		http.MethodPatch,
		http.MethodDelete,
		http.MethodHead,
		http.MethodOptions:
		return true
	default:
		return false
	}
}

func defaultString(value, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}

	return value
}
