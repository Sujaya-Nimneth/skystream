package clickhouse

import (
	"os"
	"strings"
	"testing"
)

func loadStatements(t *testing.T, path string) []string {
	t.Helper()
	blob, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read schema %s: %v", path, err)
	}
	var b strings.Builder
	for _, line := range strings.Split(string(blob), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "--") {
			continue
		}
		b.WriteString(line)
		b.WriteByte('\n')
	}
	var stmts []string
	for _, raw := range strings.Split(b.String(), ";") {
		if stmt := strings.TrimSpace(raw); stmt != "" {
			stmts = append(stmts, stmt)
		}
	}
	if len(stmts) == 0 {
		t.Fatal("schema: no statements found")
	}
	return stmts
}

func TestShippedSchema(t *testing.T) {
	stmts := loadStatements(t, "../../deploy/clickhouse/init.sql")
	if len(stmts) != 6 {
		t.Fatalf("got %d statements, want 6", len(stmts))
	}

	joined := strings.Join(stmts, "\n")
	for _, want := range []string{
		"CREATE DATABASE IF NOT EXISTS skystream",
		"skystream.telemetry_events",
		"ReplacingMergeTree(ingested_at_ns)",
		"PARTITION BY toYYYYMMDD(event_time)",
		"ORDER BY (icao24, event_time, event_id)",
		"TTL toDateTime(event_time) + INTERVAL 7 DAY",
		"skystream.latency_rollups_1m",
		"AggregatingMergeTree",
		"quantilesTDigestState(0.5, 0.95, 0.99)",
		"maxState(e2e_latency_ms)",
		"countState()",
		"skystream.schema_drift_events",
		"skystream.dlq_events",
		"kafka_partition",
		"kafka_offset",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("schema is missing %q", want)
		}
	}

	if strings.Contains(joined, "CREATE TABLE skystream.telemetry_events") {
		t.Error("schema statements must be idempotent")
	}
}
