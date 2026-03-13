package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/replace-me/go-distributed-jobs/internal/config"
)

const kafkaDialTimeout = 5 * time.Second

func NewKafkaClient(ctx context.Context, cfg config.Config, log *slog.Logger, extraOpts ...kgo.Opt) (*kgo.Client, error) {
	log.Info("connecting to kafka", "brokers", cfg.Kafka.Brokers, "jobs_topic", cfg.Kafka.JobsTopic)

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Kafka.Brokers...),
		kgo.DialTimeout(kafkaDialTimeout),
		kgo.ClientID("go-distributed-jobs-" + cfg.ServiceName),
	}
	opts = append(opts, extraOpts...)

	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, kafkaDialTimeout)
	defer cancel()

	if err := PingKafka(pingCtx, client); err != nil {
		client.Close()
		return nil, err
	}

	log.Info("kafka connected", "brokers", cfg.Kafka.Brokers)

	return client, nil
}

func PingKafka(ctx context.Context, client *kgo.Client) error {
	if client == nil {
		return errors.New("kafka client is nil")
	}

	if err := client.Ping(ctx); err != nil {
		return fmt.Errorf("ping kafka: %w", err)
	}

	return nil
}

func WorkerConsumerOptions(cfg config.Config) []kgo.Opt {
	return []kgo.Opt{
		kgo.ConsumerGroup(cfg.Worker.ConsumerGroup),
		kgo.ConsumeTopics(cfg.Kafka.JobsTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	}
}
