// Package metrics exposes Prometheus counters and a bounded rolling latency
// tracker for the streaming pipeline.
package metrics

import (
	"math"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// DefaultTrackerSize is the rolling window used for percentile snapshots.
const DefaultTrackerSize = 8192

// Snapshot is one percentile view of a latency tracker.
type Snapshot struct {
	Count int
	P50   float64
	P95   float64
	P99   float64
}

// LatencyTracker keeps the most recent values in a ring and computes exact
// percentiles over that window. Snapshot sorts a copy under the lock, so it is
// O(n log n); callers should cache results rather than call it per event.
type LatencyTracker struct {
	mu     sync.Mutex
	buf    []float64
	idx    int
	filled int
}

// NewLatencyTracker builds a tracker with the given window size.
func NewLatencyTracker(size int) *LatencyTracker {
	if size <= 0 {
		size = DefaultTrackerSize
	}
	return &LatencyTracker{buf: make([]float64, size)}
}

// Add records one latency value in milliseconds.
func (t *LatencyTracker) Add(v float64) {
	t.mu.Lock()
	t.buf[t.idx] = v
	t.idx = (t.idx + 1) % len(t.buf)
	if t.filled < len(t.buf) {
		t.filled++
	}
	t.mu.Unlock()
}

// Snapshot returns percentiles over the current window.
func (t *LatencyTracker) Snapshot() Snapshot {
	t.mu.Lock()
	values := make([]float64, t.filled)
	if t.filled < len(t.buf) {
		copy(values, t.buf[:t.filled])
	} else {
		copy(values, t.buf)
	}
	t.mu.Unlock()

	if len(values) == 0 {
		return Snapshot{}
	}
	sort.Float64s(values)
	return Snapshot{
		Count: len(values),
		P50:   percentile(values, 0.50),
		P95:   percentile(values, 0.95),
		P99:   percentile(values, 0.99),
	}
}

func percentile(sorted []float64, p float64) float64 {
	rank := int(math.Ceil(p*float64(len(sorted)))) - 1
	if rank < 0 {
		rank = 0
	}
	if rank >= len(sorted) {
		rank = len(sorted) - 1
	}
	return sorted[rank]
}

// Metrics owns the Prometheus registry and latency windows for one process.
type Metrics struct {
	registry *prometheus.Registry

	eventsIngested  prometheus.Counter
	eventsPersisted prometheus.Counter
	dlqTotal        prometheus.Counter
	schemaDrift     prometheus.Counter
	flushErrors     prometheus.Counter
	e2eLatency      prometheus.Histogram
	batchSize       prometheus.Histogram

	e2eTracker   *LatencyTracker
	flushTracker *LatencyTracker
}

// New builds a metrics set with a private registry.
func New() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		eventsIngested: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "skystream_events_ingested_total",
			Help: "Records consumed from telemetry.raw.",
		}),
		eventsPersisted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "skystream_events_persisted_total",
			Help: "Telemetry events acknowledged by ClickHouse.",
		}),
		dlqTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "skystream_dlq_total",
			Help: "Records routed to the dead-letter queue.",
		}),
		schemaDrift: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "skystream_schema_drift_total",
			Help: "Schema drift occurrences detected.",
		}),
		flushErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "skystream_clickhouse_flush_errors_total",
			Help: "Failed ClickHouse batch flushes.",
		}),
		e2eLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "skystream_e2e_latency_ms",
			Help:    "End-to-end latency from ingest to ClickHouse persistence.",
			Buckets: []float64{1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000},
		}),
		batchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "skystream_batch_size",
			Help:    "Rows per ClickHouse batch flush.",
			Buckets: []float64{1, 10, 50, 100, 250, 500, 1000, 2000, 5000},
		}),
		e2eTracker:   NewLatencyTracker(DefaultTrackerSize),
		flushTracker: NewLatencyTracker(DefaultTrackerSize),
	}
	m.registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.eventsIngested,
		m.eventsPersisted,
		m.dlqTotal,
		m.schemaDrift,
		m.flushErrors,
		m.e2eLatency,
		m.batchSize,
	)
	return m
}

// Handler serves the Prometheus exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// IncIngested counts one consumed record.
func (m *Metrics) IncIngested() { m.eventsIngested.Inc() }

// AddPersisted counts ClickHouse-acknowledged events.
func (m *Metrics) AddPersisted(n int) {
	if n > 0 {
		m.eventsPersisted.Add(float64(n))
	}
}

// IncDLQ counts one dead-lettered record.
func (m *Metrics) IncDLQ() { m.dlqTotal.Inc() }

// IncDrift counts one detected drift occurrence.
func (m *Metrics) IncDrift() { m.schemaDrift.Inc() }

// ObserveE2E records an end-to-end latency in milliseconds.
func (m *Metrics) ObserveE2E(ms float64) {
	if ms < 0 {
		return
	}
	m.e2eLatency.Observe(ms)
	m.e2eTracker.Add(ms)
}

// ObserveFlush records a ClickHouse batch flush.
func (m *Metrics) ObserveFlush(rows int, duration time.Duration, err error) {
	m.batchSize.Observe(float64(rows))
	m.flushTracker.Add(float64(duration) / float64(time.Millisecond))
	if err != nil {
		m.flushErrors.Inc()
	}
}

// E2ESnapshot returns rolling end-to-end latency percentiles.
func (m *Metrics) E2ESnapshot() Snapshot { return m.e2eTracker.Snapshot() }

// FlushSnapshot returns rolling flush latency percentiles.
func (m *Metrics) FlushSnapshot() Snapshot { return m.flushTracker.Snapshot() }
