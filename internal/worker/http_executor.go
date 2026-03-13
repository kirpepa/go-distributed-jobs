package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/replace-me/go-distributed-jobs/internal/config"
	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

type HTTPCallExecutor struct {
	client *http.Client
	cfg    config.Config
	log    *slog.Logger
}

func NewHTTPCallExecutor(cfg config.Config, log *slog.Logger) *HTTPCallExecutor {
	return &HTTPCallExecutor{
		client: &http.Client{},
		cfg:    cfg,
		log:    log,
	}
}

func (e *HTTPCallExecutor) Execute(ctx context.Context, instance domain.JobInstance, _ domain.JobDefinition) (json.RawMessage, error) {
	payload, bodyBytes, err := decodeHTTPCallPayload(instance.Payload)
	if err != nil {
		return nil, Permanent(err)
	}

	parsedURL, err := url.Parse(payload.URL)
	if err != nil {
		return nil, Permanent(fmt.Errorf("parse http_call url: %w", err))
	}

	if parsedURL.Scheme != "http" && parsedURL.Scheme != "https" {
		return nil, Permanent(fmt.Errorf("http_call supports only http/https schemes"))
	}

	timeout := e.cfg.Worker.HTTPExecutorDefaultTimeout
	if payload.TimeoutSec != nil && *payload.TimeoutSec > 0 {
		timeout = time.Duration(*payload.TimeoutSec) * time.Second
	}

	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	request, err := http.NewRequestWithContext(execCtx, payload.Method, parsedURL.String(), bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, Permanent(fmt.Errorf("build http_call request: %w", err))
	}

	for key, value := range payload.Headers {
		request.Header.Set(key, value)
	}

	if len(bodyBytes) > 0 && request.Header.Get("Content-Type") == "" {
		request.Header.Set("Content-Type", "application/json")
	}

	startedAt := time.Now()
	response, err := e.client.Do(request)
	if err != nil {
		if execCtx.Err() == context.DeadlineExceeded {
			return nil, Retryable(fmt.Errorf("http_call request timed out after %s", timeout))
		}

		return nil, Retryable(fmt.Errorf("http_call transport error: %w", err))
	}
	defer response.Body.Close()

	body, truncated, err := readHTTPResponseBody(response.Body, e.cfg.Worker.HTTPExecutorMaxBodyBytes)
	if err != nil {
		return nil, Retryable(fmt.Errorf("read http_call response body: %w", err))
	}

	resultHeaders := limitHTTPHeaders(response.Header, 16)
	duration := time.Since(startedAt)

	result, err := json.Marshal(map[string]any{
		"ok":                     response.StatusCode >= 200 && response.StatusCode < 300,
		"executor":               "http_call",
		"method":                 payload.Method,
		"url":                    parsedURL.String(),
		"status_code":            response.StatusCode,
		"duration_ms":            duration.Milliseconds(),
		"body_preview":           string(body),
		"body_preview_bytes":     len(body),
		"body_preview_truncated": truncated,
		"headers":                resultHeaders,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal http_call result: %w", err)
	}

	e.log.Info(
		"http_call executor completed",
		"job_instance_id", instance.ID,
		"method", payload.Method,
		"url", parsedURL.String(),
		"status_code", response.StatusCode,
		"duration_ms", duration.Milliseconds(),
		"response_truncated", truncated,
	)

	switch {
	case response.StatusCode >= 200 && response.StatusCode < 300:
		return result, nil
	case response.StatusCode >= 500:
		return result, Retryable(fmt.Errorf("http_call returned retryable status %d", response.StatusCode))
	default:
		return result, Permanent(fmt.Errorf("http_call returned non-retryable status %d", response.StatusCode))
	}
}

func decodeHTTPCallPayload(raw json.RawMessage) (domain.HTTPCallPayload, []byte, error) {
	return domain.DecodeHTTPCallPayload(raw)
}

func readHTTPResponseBody(body io.Reader, maxBytes int) ([]byte, bool, error) {
	limited := io.LimitReader(body, int64(maxBytes)+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, false, err
	}

	if len(data) > maxBytes {
		return data[:maxBytes], true, nil
	}

	return data, false, nil
}

func limitHTTPHeaders(headers http.Header, maxItems int) map[string]string {
	if len(headers) == 0 {
		return map[string]string{}
	}

	result := make(map[string]string)
	count := 0
	for key, values := range headers {
		if count >= maxItems {
			result["_truncated"] = "true"
			break
		}

		if len(values) == 0 {
			continue
		}

		result[key] = values[0]
		count++
	}

	return result
}
