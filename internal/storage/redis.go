package storage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/replace-me/go-distributed-jobs/internal/config"
)

const redisTimeout = 5 * time.Second

func NewRedisClient(ctx context.Context, cfg config.Config, log *slog.Logger) (*redis.Client, error) {
	log.Info("connecting to redis", "addr", cfg.Redis.Addr, "db", cfg.Redis.DB)

	client := redis.NewClient(&redis.Options{
		Addr:         cfg.Redis.Addr,
		Password:     cfg.Redis.Password,
		DB:           cfg.Redis.DB,
		DialTimeout:  redisTimeout,
		ReadTimeout:  redisTimeout,
		WriteTimeout: redisTimeout,
	})

	pingCtx, cancel := context.WithTimeout(ctx, redisTimeout)
	defer cancel()

	if err := PingRedis(pingCtx, client); err != nil {
		_ = client.Close()
		return nil, err
	}

	log.Info("redis connected", "addr", cfg.Redis.Addr, "db", cfg.Redis.DB)

	return client, nil
}

func PingRedis(ctx context.Context, client *redis.Client) error {
	if client == nil {
		return errors.New("redis client is nil")
	}

	if err := client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("ping redis: %w", err)
	}

	return nil
}
