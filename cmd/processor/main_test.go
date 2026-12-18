package main

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"skystream/internal/metrics"
	"skystream/internal/model"
)

func TestAcknowledgedLatencyIncludesSend(t *testing.T) {
	m := metrics.New()
	start := time.Unix(1700000000, 0)
	rows := []model.TelemetryEvent{{IngestedAtNS: start.UnixNano(), E2ELatencyMS: 2}}
	recordAcknowledgement(m, rows, start.Add(52*time.Millisecond))

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		"skystream_e2e_latency_ms_count 1",
		"skystream_e2e_latency_ms_sum 52",
		"skystream_events_persisted_total 1",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("exposition missing %q", want)
		}
	}
	if rows[0].E2ELatencyMS != 2 {
		t.Fatal("mutated pre-send measurement")
	}
}
