package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const namespace = "gdj"

type Metrics struct {
	registry *prometheus.Registry

	jobsCreatedTotal          prometheus.Counter
	jobsSucceededTotal        prometheus.Counter
	jobsFailedTotal           prometheus.Counter
	jobsCancelledTotal        prometheus.Counter
	jobsDeduplicatedTotal     prometheus.Counter
	jobsRateLimitedTotal      prometheus.Counter
	jobsRetriedTotal          prometheus.Counter
	outboxPublishedTotal      prometheus.Counter
	outboxPublishFailedTotal  prometheus.Counter
	recoveryActionsTotal      prometheus.Counter
	dagRunsCreatedTotal       prometheus.Counter
	dagChildrenReleasedTotal  prometheus.Counter
	dagChildrenCancelledTotal prometheus.Counter
	jobExecutionDuration      *prometheus.HistogramVec
	outboxPublishDuration     *prometheus.HistogramVec
	schedulerLeader           prometheus.Gauge
	outboxPendingCount        prometheus.Gauge
	stuckJobsCount            prometheus.Gauge
	executorRunsTotal         *prometheus.CounterVec
}

func New(service string) *Metrics {
	registry := prometheus.NewRegistry()
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{
		registry: registry,
		jobsCreatedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "jobs_created_total",
			Help:      "Total number of job instances created.",
		}),
		jobsSucceededTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "jobs_succeeded_total",
			Help:      "Total number of job instances finished successfully.",
		}),
		jobsFailedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "jobs_failed_total",
			Help:      "Total number of job instances finished with failure.",
		}),
		jobsCancelledTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "jobs_cancelled_total",
			Help:      "Total number of job instances finished as cancelled.",
		}),
		jobsDeduplicatedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "jobs_deduplicated_total",
			Help:      "Total number of job instances handled via deduplication.",
		}),
		jobsRateLimitedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "jobs_rate_limited_total",
			Help:      "Total number of job instances rescheduled because of rate limiting.",
		}),
		jobsRetriedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "jobs_retried_total",
			Help:      "Total number of job retry schedules created.",
		}),
		outboxPublishedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "outbox_published_total",
			Help:      "Total number of outbox messages successfully published to Kafka.",
		}),
		outboxPublishFailedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "outbox_publish_failed_total",
			Help:      "Total number of outbox publish attempts that failed before Kafka acknowledged them.",
		}),
		recoveryActionsTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "recovery_actions_total",
			Help:      "Total number of scheduler recovery actions applied to stale jobs.",
		}),
		dagRunsCreatedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "dag_runs_created_total",
			Help:      "Total number of DAG execution groups created.",
		}),
		dagChildrenReleasedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "dag_children_released_total",
			Help:      "Total number of blocked DAG child jobs released after parent success.",
		}),
		dagChildrenCancelledTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "dag_children_cancelled_total",
			Help:      "Total number of DAG child jobs cancelled because of upstream failure or cancellation.",
		}),
		jobExecutionDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "job_execution_duration_seconds",
			Help:      "Duration of job execution attempts in seconds.",
			Buckets:   []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
		}, []string{"executor", "outcome"}),
		outboxPublishDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "outbox_publish_duration_seconds",
			Help:      "Duration of outbox publish attempts in seconds.",
			Buckets:   []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5},
		}, []string{"outcome"}),
		schedulerLeader: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "scheduler_leader",
			Help:      "Whether the current scheduler instance is the leader (1) or not (0).",
		}),
		outboxPendingCount: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "outbox_pending_count",
			Help:      "Current number of pending outbox messages.",
		}),
		stuckJobsCount: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Name:      "stuck_jobs_count",
			Help:      "Current number of running jobs considered stale by recovery logic.",
		}),
		executorRunsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "worker_executor_runs_total",
			Help:      "Total number of executor runs by executor and outcome.",
		}, []string{"executor", "outcome"}),
	}

	registry.MustRegister(
		m.jobsCreatedTotal,
		m.jobsSucceededTotal,
		m.jobsFailedTotal,
		m.jobsCancelledTotal,
		m.jobsDeduplicatedTotal,
		m.jobsRateLimitedTotal,
		m.jobsRetriedTotal,
		m.outboxPublishedTotal,
		m.outboxPublishFailedTotal,
		m.recoveryActionsTotal,
		m.dagRunsCreatedTotal,
		m.dagChildrenReleasedTotal,
		m.dagChildrenCancelledTotal,
		m.jobExecutionDuration,
		m.outboxPublishDuration,
		m.schedulerLeader,
		m.outboxPendingCount,
		m.stuckJobsCount,
		m.executorRunsTotal,
	)

	return m
}

func (m *Metrics) Handler() http.Handler {
	if m == nil {
		return http.NotFoundHandler()
	}

	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) Registry() *prometheus.Registry {
	if m == nil {
		return nil
	}

	return m.registry
}

func (m *Metrics) JobsCreated() {
	if m != nil {
		m.jobsCreatedTotal.Inc()
	}
}

func (m *Metrics) JobsSucceeded() {
	if m != nil {
		m.jobsSucceededTotal.Inc()
	}
}

func (m *Metrics) JobsFailed() {
	if m != nil {
		m.jobsFailedTotal.Inc()
	}
}

func (m *Metrics) JobsCancelled() {
	if m != nil {
		m.jobsCancelledTotal.Inc()
	}
}

func (m *Metrics) JobsDeduplicated() {
	if m != nil {
		m.jobsDeduplicatedTotal.Inc()
	}
}

func (m *Metrics) JobsRateLimited() {
	if m != nil {
		m.jobsRateLimitedTotal.Inc()
	}
}

func (m *Metrics) JobsRetried() {
	if m != nil {
		m.jobsRetriedTotal.Inc()
	}
}

func (m *Metrics) OutboxPublished(duration time.Duration) {
	if m == nil {
		return
	}

	m.outboxPublishedTotal.Inc()
	m.outboxPublishDuration.WithLabelValues("success").Observe(duration.Seconds())
}

func (m *Metrics) OutboxPublishFailed(duration time.Duration) {
	if m == nil {
		return
	}

	m.outboxPublishFailedTotal.Inc()
	m.outboxPublishDuration.WithLabelValues("failed").Observe(duration.Seconds())
}

func (m *Metrics) RecoveryAction() {
	if m != nil {
		m.recoveryActionsTotal.Inc()
	}
}

func (m *Metrics) DAGRunsCreated() {
	if m != nil {
		m.dagRunsCreatedTotal.Inc()
	}
}

func (m *Metrics) DAGChildrenReleased() {
	if m != nil {
		m.dagChildrenReleasedTotal.Inc()
	}
}

func (m *Metrics) DAGChildrenCancelled() {
	if m != nil {
		m.dagChildrenCancelledTotal.Inc()
	}
}

func (m *Metrics) ObserveJobExecution(executor, outcome string, duration time.Duration) {
	if m == nil {
		return
	}

	m.jobExecutionDuration.WithLabelValues(executor, outcome).Observe(duration.Seconds())
	m.executorRunsTotal.WithLabelValues(executor, outcome).Inc()
}

func (m *Metrics) SetSchedulerLeader(isLeader bool) {
	if m == nil {
		return
	}

	if isLeader {
		m.schedulerLeader.Set(1)
		return
	}

	m.schedulerLeader.Set(0)
}

func (m *Metrics) SetOutboxPendingCount(value int) {
	if m != nil {
		m.outboxPendingCount.Set(float64(value))
	}
}

func (m *Metrics) SetStuckJobsCount(value int) {
	if m != nil {
		m.stuckJobsCount.Set(float64(value))
	}
}
