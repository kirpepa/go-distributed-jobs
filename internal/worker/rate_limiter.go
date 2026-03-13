package worker

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/replace-me/go-distributed-jobs/internal/domain"
)

const (
	rateLimitKeyPrefix = "gdj:rate_limit:"
	rateLimitWindow    = time.Minute
)

var rateLimitAcquireScript = redis.NewScript(`
local added = redis.call("SADD", KEYS[1], ARGV[1])
local count = redis.call("SCARD", KEYS[1])
if count == 1 then
	redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
if added == 0 then
	return {1, count}
end
if count <= tonumber(ARGV[3]) then
	return {1, count}
end
redis.call("SREM", KEYS[1], ARGV[1])
return {0, count - 1}
`)

type RateLimitDecision struct {
	Applicable    bool
	Allowed       bool
	NextAvailable time.Time
}

type RateLimiter struct {
	redis *redis.Client
}

func NewRateLimiter(redisClient *redis.Client) *RateLimiter {
	return &RateLimiter{redis: redisClient}
}

func (r *RateLimiter) Check(ctx context.Context, definition domain.JobDefinition, instance domain.JobInstance, now time.Time) (RateLimitDecision, error) {
	if !definition.HasRateLimit() {
		return RateLimitDecision{Applicable: false, Allowed: true}, nil
	}

	windowStart := now.UTC().Truncate(rateLimitWindow)
	windowEnd := windowStart.Add(rateLimitWindow)
	key := fmt.Sprintf("%s%s:%d", rateLimitKeyPrefix, definition.ID, windowStart.Unix())

	result, err := rateLimitAcquireScript.Run(
		ctx,
		r.redis,
		[]string{key},
		instance.ID,
		int64((2 * rateLimitWindow).Milliseconds()),
		*definition.RateLimitPerMinute,
	).Result()
	if err != nil {
		return RateLimitDecision{}, fmt.Errorf("acquire rate limit slot: %w", err)
	}

	values, ok := result.([]any)
	if !ok || len(values) != 2 {
		return RateLimitDecision{}, fmt.Errorf("unexpected rate limit script result: %T", result)
	}

	allowed := scriptInt64(values[0]) == 1

	return RateLimitDecision{
		Applicable:    true,
		Allowed:       allowed,
		NextAvailable: windowEnd,
	}, nil
}
