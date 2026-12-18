package main

import (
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
	if snapshot := m.E2ESnapshot(); snapshot.Count != 1 || snapshot.P50 != 52 {
		t.Fatal(snapshot)
	}
	if rows[0].E2ELatencyMS != 2 {
		t.Fatal("mutated pre-send measurement")
	}
}
