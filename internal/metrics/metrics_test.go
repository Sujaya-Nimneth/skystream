package metrics

import (
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestLatencyTrackerPercentiles(t *testing.T) {
	tr := NewLatencyTracker(1000)
	for i := 1; i <= 100; i++ {
		tr.Add(float64(i))
	}
	snap := tr.Snapshot()
	if snap.Count != 100 {
		t.Fatalf("count = %d", snap.Count)
	}
	if snap.P50 != 50 || snap.P95 != 95 || snap.P99 != 99 {
		t.Errorf("percentiles = %+v", snap)
	}
}

func TestLatencyTrackerRingWrap(t *testing.T) {
	tr := NewLatencyTracker(5)
	for i := 1; i <= 10; i++ {
		tr.Add(float64(i))
	}
	snap := tr.Snapshot()
	if snap.Count != 5 {
		t.Fatalf("count = %d, want 5", snap.Count)
	}
	if snap.P50 != 8 || snap.P99 != 10 {
		t.Errorf("percentiles = %+v, want window 6..10", snap)
	}
}

func TestLatencyTrackerConcurrent(t *testing.T) {
	tr := NewLatencyTracker(256)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				tr.Add(float64(i))
				_ = tr.Snapshot()
			}
		}()
	}
	wg.Wait()
	if snap := tr.Snapshot(); snap.Count != 256 {
		t.Errorf("count = %d, want 256", snap.Count)
	}
}

func TestMetricsExposition(t *testing.T) {
	m := New()
	m.IncIngested()
	m.IncDLQ()
	m.IncDrift()
	m.AddPersisted(3)
	m.ObserveE2E(12.5)
	m.ObserveFlush(2000, 15*time.Millisecond, nil)
	m.ObserveFlush(10, 5*time.Millisecond, errors.New("boom"))

	req := httptest.NewRequest("GET", "/metrics", nil)
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, req)
	body, _ := io.ReadAll(rec.Result().Body)

	if rec.Code != 200 {
		t.Fatalf("status = %d", rec.Code)
	}
	for _, name := range []string{
		"skystream_events_ingested_total",
		"skystream_events_persisted_total",
		"skystream_dlq_total",
		"skystream_schema_drift_total",
		"skystream_e2e_latency_ms_bucket",
		"skystream_batch_size_bucket",
		"skystream_clickhouse_flush_errors_total",
		"process_resident_memory_bytes",
		"process_cpu_seconds_total",
	} {
		if !strings.Contains(string(body), name) {
			t.Errorf("exposition missing %s", name)
		}
	}

	if snap := m.E2ESnapshot(); snap.Count != 1 || snap.P50 != 12.5 {
		t.Errorf("e2e snapshot = %+v", snap)
	}
	if snap := m.FlushSnapshot(); snap.Count != 2 {
		t.Errorf("flush snapshot = %+v", snap)
	}
}
