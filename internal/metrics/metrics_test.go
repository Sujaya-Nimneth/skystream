package metrics

import (
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsExposition(t *testing.T) {
	m := New()
	m.IncIngested()
	m.IncDLQ()
	m.IncDrift()
	m.AddPersisted(3)
	m.ObserveE2E(12.5)
	m.ObserveFlush(2000, nil)
	m.ObserveFlush(10, errors.New("boom"))

	req := httptest.NewRequest("GET", "/metrics", nil)
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, req)
	body, _ := io.ReadAll(rec.Result().Body)

	if rec.Code != 200 {
		t.Fatalf("status = %d", rec.Code)
	}
	for _, name := range []string{
		"skystream_events_ingested_total",
		"skystream_events_persisted_total 3",
		"skystream_dlq_total 1",
		"skystream_schema_drift_total 1",
		"skystream_e2e_latency_ms_bucket",
		"skystream_e2e_latency_ms_count 1",
		"skystream_e2e_latency_ms_sum 12.5",
		"skystream_batch_size_bucket",
		"skystream_clickhouse_flush_errors_total 1",
		"process_resident_memory_bytes",
		"process_cpu_seconds_total",
	} {
		if !strings.Contains(string(body), name) {
			t.Errorf("exposition missing %s", name)
		}
	}
}
