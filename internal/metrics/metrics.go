// Package metrics exposes Prometheus counters and histograms for the streaming
// pipeline.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics owns the Prometheus registry for one process.
type Metrics struct {
	registry *prometheus.Registry

	eventsIngested  prometheus.Counter
	eventsPersisted prometheus.Counter
	dlqTotal        prometheus.Counter
	schemaDrift     prometheus.Counter
	flushErrors     prometheus.Counter
	e2eLatency      prometheus.Histogram
	batchSize       prometheus.Histogram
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
}

// ObserveFlush records a ClickHouse batch flush.
func (m *Metrics) ObserveFlush(rows int, err error) {
	m.batchSize.Observe(float64(rows))
	if err != nil {
		m.flushErrors.Inc()
	}
}
