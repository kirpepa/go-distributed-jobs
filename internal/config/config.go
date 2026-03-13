package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	ServiceName     string
	AppEnv          string
	LogLevel        string
	HTTPAddr        string
	PostgresDSN     string
	DebugEndpoints  bool
	Metrics         MetricsConfig
	Outbox          OutboxConfig
	Scheduler       SchedulerConfig
	Redis           RedisConfig
	Kafka           KafkaConfig
	Worker          WorkerConfig
	ShutdownTimeout time.Duration
}

type MetricsConfig struct {
	Enabled bool
	Addr    string
}

type OutboxConfig struct {
	PollInterval time.Duration
	BatchSize    int
	ClaimTimeout time.Duration
}

type RedisConfig struct {
	Addr     string
	Password string
	DB       int
}

type SchedulerConfig struct {
	LeaderLockKey           string
	LeaderTTL               time.Duration
	LeaderRenewInterval     time.Duration
	PlannerInterval         time.Duration
	RecoveryInterval        time.Duration
	DefaultExecutionTimeout time.Duration
}

type KafkaConfig struct {
	Brokers   []string
	JobsTopic string
}

type WorkerConfig struct {
	ConsumerGroup              string
	PollTimeout                time.Duration
	HeartbeatInterval          time.Duration
	DedupTTL                   time.Duration
	HTTPExecutorDefaultTimeout time.Duration
	HTTPExecutorMaxBodyBytes   int
}

func Load() (Config, error) {
	redisDB, err := getInt("REDIS_DB", 0)
	if err != nil {
		return Config{}, err
	}

	outboxBatchSize, err := getInt("OUTBOX_BATCH_SIZE", 10)
	if err != nil {
		return Config{}, err
	}

	shutdownTimeout, err := getDuration("SHUTDOWN_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}

	outboxPollInterval, err := getDuration("OUTBOX_POLL_INTERVAL", 2*time.Second)
	if err != nil {
		return Config{}, err
	}

	outboxClaimTimeout, err := getDuration("OUTBOX_CLAIM_TIMEOUT", 30*time.Second)
	if err != nil {
		return Config{}, err
	}

	schedulerLeaderTTL, err := getDuration("SCHEDULER_LEADER_TTL", 15*time.Second)
	if err != nil {
		return Config{}, err
	}

	schedulerLeaderRenewInterval, err := getDuration("SCHEDULER_LEADER_RENEW_INTERVAL", 5*time.Second)
	if err != nil {
		return Config{}, err
	}

	schedulerPlannerInterval, err := getDuration("SCHEDULER_PLANNER_INTERVAL", 5*time.Second)
	if err != nil {
		return Config{}, err
	}

	schedulerRecoveryInterval, err := getDuration("SCHEDULER_RECOVERY_INTERVAL", 10*time.Second)
	if err != nil {
		return Config{}, err
	}

	defaultExecutionTimeout, err := getDuration("DEFAULT_EXECUTION_TIMEOUT", time.Minute)
	if err != nil {
		return Config{}, err
	}

	workerPollTimeout, err := getDuration("WORKER_POLL_TIMEOUT", 2*time.Second)
	if err != nil {
		return Config{}, err
	}

	workerHeartbeatInterval, err := getDuration("WORKER_HEARTBEAT_INTERVAL", 5*time.Second)
	if err != nil {
		return Config{}, err
	}

	dedupTTL, err := getDuration("DEDUP_TTL", time.Hour)
	if err != nil {
		return Config{}, err
	}

	httpExecutorDefaultTimeout, err := getDuration("HTTP_EXECUTOR_TIMEOUT_DEFAULT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}

	httpExecutorMaxBodyBytes, err := getInt("HTTP_EXECUTOR_MAX_BODY_BYTES", 1<<20)
	if err != nil {
		return Config{}, err
	}

	cfg := Config{
		AppEnv:         getString("APP_ENV", "local"),
		LogLevel:       getString("LOG_LEVEL", "info"),
		HTTPAddr:       getString("HTTP_ADDR", ":8080"),
		PostgresDSN:    getString("POSTGRES_DSN", "postgres://postgres:postgres@localhost:5432/distributed_jobs?sslmode=disable"),
		DebugEndpoints: getBool("DEBUG_ENDPOINTS_ENABLED", true),
		Metrics: MetricsConfig{
			Enabled: getBool("METRICS_ENABLED", true),
			Addr:    getString("METRICS_ADDR", ""),
		},
		Outbox: OutboxConfig{
			PollInterval: outboxPollInterval,
			BatchSize:    outboxBatchSize,
			ClaimTimeout: outboxClaimTimeout,
		},
		Scheduler: SchedulerConfig{
			LeaderLockKey:           getString("SCHEDULER_LEADER_LOCK_KEY", "gdj:scheduler:leader"),
			LeaderTTL:               schedulerLeaderTTL,
			LeaderRenewInterval:     schedulerLeaderRenewInterval,
			PlannerInterval:         schedulerPlannerInterval,
			RecoveryInterval:        schedulerRecoveryInterval,
			DefaultExecutionTimeout: defaultExecutionTimeout,
		},
		Redis: RedisConfig{
			Addr:     getString("REDIS_ADDR", "localhost:6379"),
			Password: getString("REDIS_PASSWORD", ""),
			DB:       redisDB,
		},
		Kafka: KafkaConfig{
			Brokers:   getCSV("KAFKA_BROKERS", []string{"localhost:9092"}),
			JobsTopic: getString("KAFKA_JOBS_TOPIC", "jobs.execute"),
		},
		Worker: WorkerConfig{
			ConsumerGroup:              getString("WORKER_CONSUMER_GROUP", "go-distributed-jobs-worker"),
			PollTimeout:                workerPollTimeout,
			HeartbeatInterval:          workerHeartbeatInterval,
			DedupTTL:                   dedupTTL,
			HTTPExecutorDefaultTimeout: httpExecutorDefaultTimeout,
			HTTPExecutorMaxBodyBytes:   httpExecutorMaxBodyBytes,
		},
		ShutdownTimeout: shutdownTimeout,
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func (c *Config) ApplyServiceDefaults() {
	if !c.Metrics.Enabled || strings.TrimSpace(c.Metrics.Addr) != "" {
		return
	}

	switch c.ServiceName {
	case "scheduler":
		c.Metrics.Addr = ":9101"
	case "worker":
		c.Metrics.Addr = ":9102"
	}
}

func (c Config) Validate() error {
	var errs []error

	if strings.TrimSpace(c.AppEnv) == "" {
		errs = append(errs, errors.New("APP_ENV must not be empty"))
	}

	if !isSupportedLogLevel(c.LogLevel) {
		errs = append(errs, fmt.Errorf("LOG_LEVEL must be one of debug, info, warn, error: %q", c.LogLevel))
	}

	if strings.TrimSpace(c.HTTPAddr) == "" {
		errs = append(errs, errors.New("HTTP_ADDR must not be empty"))
	}

	if strings.TrimSpace(c.PostgresDSN) == "" {
		errs = append(errs, errors.New("POSTGRES_DSN must not be empty"))
	}

	if c.Metrics.Enabled && c.ServiceName != "" && c.ServiceName != "api" && strings.TrimSpace(c.Metrics.Addr) == "" {
		errs = append(errs, errors.New("METRICS_ADDR must not be empty when metrics are enabled for non-api services"))
	}

	if c.Outbox.PollInterval <= 0 {
		errs = append(errs, errors.New("OUTBOX_POLL_INTERVAL must be greater than zero"))
	}

	if c.Outbox.BatchSize <= 0 {
		errs = append(errs, errors.New("OUTBOX_BATCH_SIZE must be greater than zero"))
	}

	if c.Outbox.ClaimTimeout <= 0 {
		errs = append(errs, errors.New("OUTBOX_CLAIM_TIMEOUT must be greater than zero"))
	}

	if strings.TrimSpace(c.Scheduler.LeaderLockKey) == "" {
		errs = append(errs, errors.New("SCHEDULER_LEADER_LOCK_KEY must not be empty"))
	}

	if c.Scheduler.LeaderTTL <= 0 {
		errs = append(errs, errors.New("SCHEDULER_LEADER_TTL must be greater than zero"))
	}

	if c.Scheduler.LeaderRenewInterval <= 0 {
		errs = append(errs, errors.New("SCHEDULER_LEADER_RENEW_INTERVAL must be greater than zero"))
	}

	if c.Scheduler.LeaderRenewInterval >= c.Scheduler.LeaderTTL {
		errs = append(errs, errors.New("SCHEDULER_LEADER_RENEW_INTERVAL must be less than SCHEDULER_LEADER_TTL"))
	}

	if c.Scheduler.PlannerInterval <= 0 {
		errs = append(errs, errors.New("SCHEDULER_PLANNER_INTERVAL must be greater than zero"))
	}

	if c.Scheduler.RecoveryInterval <= 0 {
		errs = append(errs, errors.New("SCHEDULER_RECOVERY_INTERVAL must be greater than zero"))
	}

	if c.Scheduler.DefaultExecutionTimeout <= 0 {
		errs = append(errs, errors.New("DEFAULT_EXECUTION_TIMEOUT must be greater than zero"))
	}

	if strings.TrimSpace(c.Redis.Addr) == "" {
		errs = append(errs, errors.New("REDIS_ADDR must not be empty"))
	}

	if c.Redis.DB < 0 {
		errs = append(errs, errors.New("REDIS_DB must be zero or greater"))
	}

	if len(c.Kafka.Brokers) == 0 {
		errs = append(errs, errors.New("KAFKA_BROKERS must contain at least one broker"))
	}

	if strings.TrimSpace(c.Kafka.JobsTopic) == "" {
		errs = append(errs, errors.New("KAFKA_JOBS_TOPIC must not be empty"))
	}

	if strings.TrimSpace(c.Worker.ConsumerGroup) == "" {
		errs = append(errs, errors.New("WORKER_CONSUMER_GROUP must not be empty"))
	}

	if c.Worker.PollTimeout <= 0 {
		errs = append(errs, errors.New("WORKER_POLL_TIMEOUT must be greater than zero"))
	}

	if c.Worker.HeartbeatInterval <= 0 {
		errs = append(errs, errors.New("WORKER_HEARTBEAT_INTERVAL must be greater than zero"))
	}

	if c.Worker.DedupTTL <= 0 {
		errs = append(errs, errors.New("DEDUP_TTL must be greater than zero"))
	}

	if c.Worker.HTTPExecutorDefaultTimeout <= 0 {
		errs = append(errs, errors.New("HTTP_EXECUTOR_TIMEOUT_DEFAULT must be greater than zero"))
	}

	if c.Worker.HTTPExecutorMaxBodyBytes <= 0 {
		errs = append(errs, errors.New("HTTP_EXECUTOR_MAX_BODY_BYTES must be greater than zero"))
	}

	if c.ShutdownTimeout <= 0 {
		errs = append(errs, errors.New("SHUTDOWN_TIMEOUT must be greater than zero"))
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}

	return nil
}

func (c Config) IsLocal() bool {
	switch strings.ToLower(strings.TrimSpace(c.AppEnv)) {
	case "local", "development", "dev", "test":
		return true
	default:
		return false
	}
}

func getString(key, defaultValue string) string {
	value, ok := os.LookupEnv(key)
	if !ok {
		return defaultValue
	}

	return strings.TrimSpace(value)
}

func getInt(key string, defaultValue int) (int, error) {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return defaultValue, nil
	}

	value, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}

	return value, nil
}

func getDuration(key string, defaultValue time.Duration) (time.Duration, error) {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return defaultValue, nil
	}

	value, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}

	return value, nil
}

func getCSV(key string, defaultValue []string) []string {
	raw, ok := os.LookupEnv(key)
	if !ok {
		return append([]string(nil), defaultValue...)
	}

	parts := strings.Split(raw, ",")
	values := make([]string, 0, len(parts))

	for _, part := range parts {
		value := strings.TrimSpace(part)
		if value == "" {
			continue
		}

		values = append(values, value)
	}

	if len(values) == 0 {
		return nil
	}

	return values
}

func getBool(key string, defaultValue bool) bool {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return defaultValue
	}

	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "y", "on":
		return true
	case "0", "false", "no", "n", "off":
		return false
	default:
		return defaultValue
	}
}

func isSupportedLogLevel(level string) bool {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug", "info", "warn", "error":
		return true
	default:
		return false
	}
}
