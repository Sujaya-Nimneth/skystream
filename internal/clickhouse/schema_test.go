package clickhouse

import (
	"strings"
	"testing"
)

func TestShippedSchema(t *testing.T) {
	ddl, err := LoadDDL("../../deploy/clickhouse/init.sql")
	if err != nil {
		t.Fatalf("LoadDDL: %v", err)
	}
	stmts, err := SplitStatements(ddl)
	if err != nil {
		t.Fatalf("SplitStatements: %v", err)
	}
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
