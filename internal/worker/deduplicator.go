package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"text/template"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/replace-me/go-distributed-jobs/internal/config"
	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

const dedupKeyPrefix = "gdj:dedup:"

var dedupAcquireScript = redis.NewScript(`
local current = redis.call("GET", KEYS[1])
if not current then
	redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[2])
	return {1, ARGV[1]}
end
if current == ARGV[1] then
	redis.call("PEXPIRE", KEYS[1], ARGV[2])
	return {1, current}
end
return {0, current}
`)

type DedupDecision struct {
	Applicable      bool
	Allowed         bool
	Key             string
	OwnerInstanceID string
}

type Deduplicator struct {
	redis *redis.Client
	cfg   config.Config
}

func NewDeduplicator(redisClient *redis.Client, cfg config.Config) *Deduplicator {
	return &Deduplicator{
		redis: redisClient,
		cfg:   cfg,
	}
}

func (d *Deduplicator) Check(ctx context.Context, definition domain.JobDefinition, instance domain.JobInstance) (DedupDecision, error) {
	if !definition.HasDeduplication() {
		return DedupDecision{Applicable: false, Allowed: true}, nil
	}

	key, err := renderDedupKey(definition, instance)
	if err != nil {
		return DedupDecision{}, Permanent(fmt.Errorf("render dedup key: %w", err))
	}

	result, err := dedupAcquireScript.Run(
		ctx,
		d.redis,
		[]string{dedupKeyPrefix + key},
		instance.ID,
		d.cfg.Worker.DedupTTL.Milliseconds(),
	).Result()
	if err != nil {
		return DedupDecision{}, fmt.Errorf("acquire dedup key: %w", err)
	}

	values, ok := result.([]any)
	if !ok || len(values) != 2 {
		return DedupDecision{}, fmt.Errorf("unexpected dedup script result: %T", result)
	}

	allowed := scriptInt64(values[0]) == 1
	owner := fmt.Sprint(values[1])

	return DedupDecision{
		Applicable:      true,
		Allowed:         allowed,
		Key:             key,
		OwnerInstanceID: owner,
	}, nil
}

func renderDedupKey(definition domain.JobDefinition, instance domain.JobInstance) (string, error) {
	payloadData := make(map[string]any)
	if len(instance.Payload) > 0 {
		if err := json.Unmarshal(instance.Payload, &payloadData); err != nil {
			return "", fmt.Errorf("decode instance payload: %w", err)
		}
	}

	tmpl, err := template.New("dedup").
		Option("missingkey=error").
		Parse(strings.TrimSpace(*definition.DedupKeyTemplate))
	if err != nil {
		return "", fmt.Errorf("parse dedup template: %w", err)
	}

	data := map[string]any{
		"definition": map[string]any{
			"id":       definition.ID,
			"name":     definition.Name,
			"job_type": string(definition.JobType),
		},
		"instance": map[string]any{
			"id":           instance.ID,
			"scheduled_at": instance.ScheduledAt.UTC().Format(time.RFC3339),
			"available_at": instance.AvailableAt.UTC().Format(time.RFC3339),
			"attempt":      instance.Attempt,
		},
		"payload": payloadData,
	}

	var buffer bytes.Buffer
	if err := tmpl.Execute(&buffer, data); err != nil {
		return "", fmt.Errorf("execute dedup template: %w", err)
	}

	key := strings.TrimSpace(buffer.String())
	if key == "" {
		return "", fmt.Errorf("dedup template rendered empty key")
	}

	return key, nil
}

func scriptInt64(value any) int64 {
	switch v := value.(type) {
	case int64:
		return v
	case uint64:
		return int64(v)
	case int:
		return int64(v)
	default:
		return 0
	}
}
