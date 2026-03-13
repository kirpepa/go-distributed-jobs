package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os/signal"
	"syscall"
	"time"

	"github.com/replace-me/go-distributed-jobs/internal/config"
	"github.com/replace-me/go-distributed-jobs/pkg/logger"
)

type Runner func(ctx context.Context, cfg config.Config, log *slog.Logger) error

type Options struct {
	ServiceName string
	Run         Runner
}

func Run(opts Options) error {
	if err := validateOptions(opts); err != nil {
		return err
	}

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	cfg.ServiceName = opts.ServiceName
	cfg.ApplyServiceDefaults()
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("validate config: %w", err)
	}

	log, err := logger.New(logger.Options{
		Level: cfg.LogLevel,
		Local: cfg.IsLocal(),
	})
	if err != nil {
		return fmt.Errorf("init logger: %w", err)
	}

	log = log.With(
		slog.String("service", opts.ServiceName),
		slog.String("env", cfg.AppEnv),
	)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Info("service starting", "shutdown_timeout", cfg.ShutdownTimeout.String())

	runErrCh := make(chan error, 1)

	go func() {
		runErrCh <- opts.Run(ctx, cfg, log)
	}()

	select {
	case err := <-runErrCh:
		if err != nil {
			return fmt.Errorf("run service: %w", err)
		}
	case <-ctx.Done():
		log.Info("shutdown signal received")

		if err := waitForExit(runErrCh, cfg.ShutdownTimeout); err != nil {
			return err
		}
	}

	log.Info("service stopped")

	return nil
}

func validateOptions(opts Options) error {
	switch {
	case opts.ServiceName == "":
		return errors.New("service name is required")
	case opts.Run == nil:
		return errors.New("run function is required")
	default:
		return nil
	}
}

func waitForExit(runErrCh <-chan error, timeout time.Duration) error {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	select {
	case err := <-runErrCh:
		if err != nil {
			return fmt.Errorf("shutdown service: %w", err)
		}

		return nil
	case <-shutdownCtx.Done():
		return fmt.Errorf("shutdown timed out after %s", timeout)
	}
}
