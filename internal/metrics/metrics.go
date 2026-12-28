// Package metrics exposes the queue to Prometheus.
package metrics

import (
	"context"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/paradisehuman/relayq/internal/job"
	"github.com/paradisehuman/relayq/internal/store"
	"github.com/paradisehuman/relayq/internal/worker"
)

const statsTimeout = 5 * time.Second

// From 1ms to about 16 minutes.
var buckets = prometheus.ExponentialBuckets(0.001, 4, 11)

// Metrics records what this node does. It implements worker.Observer.
type Metrics struct {
	registry *prometheus.Registry
	enqueued *prometheus.CounterVec
	attempts *prometheus.CounterVec
	reaped   *prometheus.CounterVec
	duration *prometheus.HistogramVec
	wait     *prometheus.HistogramVec
}

var _ worker.Observer = (*Metrics)(nil)

// New returns metrics for one node. Job counts by state come from stats.
func New(stats *store.StatsCache) *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		enqueued: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relayq_jobs_enqueued_total", Help: "Jobs accepted by this node.",
		}, []string{"type"}),
		attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relayq_job_attempts_total", Help: "Attempts finished by this node, by outcome.",
		}, []string{"type", "outcome"}),
		reaped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "relayq_jobs_reaped_total", Help: "Jobs this node recovered from expired leases.",
		}, []string{"result"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "relayq_job_duration_seconds", Help: "Time per attempt, including recording the result.", Buckets: buckets,
		}, []string{"type"}),
		wait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "relayq_job_wait_seconds", Help: "Time from a job being due to a worker claiming it.", Buckets: buckets,
		}, []string{"type"}),
	}
	m.registry.MustRegister(m.enqueued, m.attempts, m.reaped, m.duration, m.wait, jobsCollector{stats},
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

// WatchWorkers reports how many of a pool's workers are busy.
func (m *Metrics) WatchWorkers(busy func() int, total int) {
	gauge := func(status string, value func() float64) prometheus.Collector {
		return prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "relayq_workers", Help: "Workers on this node.",
			ConstLabels: prometheus.Labels{"status": status},
		}, value)
	}
	m.registry.MustRegister(
		gauge("busy", func() float64 { return float64(busy()) }),
		gauge("total", func() float64 { return float64(total) }),
	)
}

// Handler serves the metrics in Prometheus format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{
		// A database outage should cost us the job counts, not every metric.
		ErrorHandling: promhttp.ContinueOnError,
	})
}

// JobEnqueued counts an accepted job.
func (m *Metrics) JobEnqueued(j job.Job) { m.enqueued.WithLabelValues(j.Type).Inc() }

// JobStarted implements worker.Observer.
func (m *Metrics) JobStarted(j job.Job) {
	// Both times come from the store's clock.
	m.wait.WithLabelValues(j.Type).Observe(j.StartedAt.Sub(j.RunAt).Seconds())
}

// JobFinished implements worker.Observer.
func (m *Metrics) JobFinished(j job.Job, o worker.Outcome, took time.Duration) {
	m.attempts.WithLabelValues(j.Type, string(o)).Inc()
	m.duration.WithLabelValues(j.Type).Observe(took.Seconds())
}

// JobsReaped implements worker.Observer.
func (m *Metrics) JobsReaped(r store.Reaped) {
	m.reaped.WithLabelValues("retried").Add(float64(r.Retried))
	m.reaped.WithLabelValues("dead").Add(float64(r.Dead))
}

// jobsCollector reads job counts when scraped. The counts describe the whole
// queue, so every node reports the same values.
type jobsCollector struct{ stats *store.StatsCache }

var jobsDesc = prometheus.NewDesc("relayq_jobs",
	"Jobs in the whole queue by state. Every node reports the same value: use max, not sum.", []string{"state"}, nil)

func (c jobsCollector) Describe(ch chan<- *prometheus.Desc) { ch <- jobsDesc }

func (c jobsCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), statsTimeout)
	defer cancel()
	st, err := c.stats.Stats(ctx)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(jobsDesc, err)
		return
	}
	for state, n := range map[string]int64{
		"ready": st.Ready, "scheduled": st.Scheduled, "running": st.Running, "succeeded": st.Succeeded, "dead": st.Dead,
	} {
		ch <- prometheus.MustNewConstMetric(jobsDesc, prometheus.GaugeValue, float64(n), state)
	}
}
