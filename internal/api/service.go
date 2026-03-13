package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/replace-me/go-distributed-jobs/internal/app"
	"github.com/replace-me/go-distributed-jobs/internal/config"
	obsmetrics "github.com/replace-me/go-distributed-jobs/internal/metrics"
)

const (
	httpReadTimeout   = 5 * time.Second
	httpIdleTimeout   = 60 * time.Second
	healthCheckStatus = "ok"
	readyStatus       = "ready"
	notReadyStatus    = "not_ready"
)

func Run(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	deps, err := app.NewDependencies(ctx, cfg, log)
	if err != nil {
		return fmt.Errorf("init dependencies: %w", err)
	}
	defer closeDependencies(log, deps)

	var metrics *obsmetrics.Metrics
	if cfg.Metrics.Enabled {
		metrics = obsmetrics.New(cfg.ServiceName)
	}

	apiServer := newServer(cfg, log, deps, metrics)

	router := chi.NewRouter()
	router.Use(middleware.RequestID)
	router.Use(middleware.RealIP)
	router.Use(middleware.Recoverer)
	router.Mount("/", apiServer.routes())

	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           router,
		ReadHeaderTimeout: httpReadTimeout,
		IdleTimeout:       httpIdleTimeout,
	}

	serverErrCh := make(chan error, 1)

	go func() {
		log.Info("http server listening", "addr", cfg.HTTPAddr)

		err := server.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrCh <- fmt.Errorf("listen and serve: %w", err)
			return
		}

		serverErrCh <- nil
	}()

	select {
	case err := <-serverErrCh:
		if err != nil {
			return err
		}
	case <-ctx.Done():
		log.Info("api shutdown started")

		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()

		if err := server.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shutdown http server: %w", err)
		}

		if err := <-serverErrCh; err != nil {
			return err
		}
	}

	log.Info("api runtime stopped")

	return nil
}

func closeDependencies(log *slog.Logger, deps *app.Dependencies) {
	if err := deps.Close(log); err != nil {
		log.Error("close dependencies", "error", err)
	}
}

func requestLogger(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			startedAt := time.Now()
			recorder := &statusRecorder{
				ResponseWriter: w,
				statusCode:     http.StatusOK,
			}

			next.ServeHTTP(recorder, r)

			log.Info(
				"http request completed",
				"method", r.Method,
				"path", r.URL.Path,
				"status", recorder.statusCode,
				"duration", time.Since(startedAt).String(),
			)
		})
	}
}

type statusRecorder struct {
	http.ResponseWriter
	statusCode int
}

func (r *statusRecorder) WriteHeader(statusCode int) {
	r.statusCode = statusCode
	r.ResponseWriter.WriteHeader(statusCode)
}

func nowUTC() string {
	return time.Now().UTC().Format(time.RFC3339)
}
