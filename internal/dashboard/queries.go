// Package dashboard serves the live pipeline view: ClickHouse rollups,
// Kafka consumer lag, REST endpoints, and a one-second SSE stream.
package dashboard

import (
	"fmt"
	"time"
)

const (
	summarySQL = `SELECT
	countIf(persisted_at_ns >= ?) AS recent_1m,
	countIf(persisted_at_ns >= ?) AS recent_5m,
	uniqExactIf(icao24, persisted_at_ns >= ?) AS active_aircraft
FROM skystream.telemetry_events
WHERE persisted_at_ns >= ?`

	rollupSQL = `SELECT
	quantilesTDigestMerge(0.5, 0.95, 0.99)(latency_quantiles) AS quantiles,
	countMerge(event_count) AS events,
	maxMerge(max_latency_ms) AS max_ms
FROM skystream.latency_rollups_1m
WHERE minute >= ?`

	dlqCountSQL = `SELECT count() FROM skystream.dlq_events WHERE failed_at >= ?`

	latencySQL = `SELECT
	minute,
	quantilesTDigestMerge(0.5, 0.95, 0.99)(latency_quantiles) AS quantiles,
	countMerge(event_count) AS events
FROM skystream.latency_rollups_1m
WHERE minute >= ?
GROUP BY minute
ORDER BY minute`

	flightTotalsSQL = `SELECT
	count(DISTINCT icao24) AS aircraft,
	countIf(on_ground = true) AS on_ground,
	avgOrNull(alt_baro_ft) AS avg_altitude_ft
FROM skystream.telemetry_events
WHERE persisted_at_ns >= ?`

	flightTopSQL = `SELECT
	icao24,
	count() AS events,
	max(event_time) AS last_seen,
	argMax(alt_baro_ft, event_time) AS alt_baro_ft,
	argMax(on_ground, event_time) AS on_ground
FROM skystream.telemetry_events
WHERE persisted_at_ns >= ?
GROUP BY icao24
ORDER BY events DESC
LIMIT %d`
)

// SummaryQuery returns the KPI aggregate query and its cutoff arguments.
func SummaryQuery(now time.Time) (string, []any) {
	oneMinute := now.Add(-time.Minute)
	fiveMinutes := now.Add(-5 * time.Minute)
	return summarySQL, []any{
		oneMinute.UnixNano(),
		fiveMinutes.UnixNano(),
		fiveMinutes.UnixNano(),
		fiveMinutes.UnixNano(),
	}
}

// RollupQuery returns the merged latency rollup query.
func RollupQuery(cutoff time.Time) (string, []any) {
	return rollupSQL, []any{cutoff}
}

// DLQCountQuery returns the dead-letter count query.
func DLQCountQuery(cutoff time.Time) (string, []any) {
	return dlqCountSQL, []any{cutoff}
}

// LatencyQuery returns per-minute latency and throughput points.
func LatencyQuery(cutoff time.Time) (string, []any) {
	return latencySQL, []any{cutoff}
}

// DriftQuery returns the most recent drift summaries.
func DriftQuery(limit int) string {
	return fmt.Sprintf(`SELECT
	drift_time, field_path, drift_kind, expected_type, observed_type, sample_value, occurrence_count
FROM skystream.schema_drift_events
ORDER BY drift_time DESC
LIMIT %d`, clampLimit(limit, 50, 200))
}

// DLQQuery returns the most recent dead-letter records.
func DLQQuery(limit int) string {
	return fmt.Sprintf(`SELECT
	failed_at, topic, kafka_partition, kafka_offset, error_category, error_message,
	raw_payload, payload_bytes, truncated
FROM skystream.dlq_events
ORDER BY failed_at DESC
LIMIT %d`, clampLimit(limit, 25, 100))
}

// FlightTotalsQuery returns active aircraft and altitude aggregates.
func FlightTotalsQuery(cutoff time.Time) (string, []any) {
	return flightTotalsSQL, []any{cutoff}
}

// FlightTopQuery returns the busiest aircraft in the window.
func FlightTopQuery(cutoff time.Time, limit int) (string, []any) {
	return fmt.Sprintf(flightTopSQL, clampLimit(limit, 10, 50)), []any{cutoff}
}

func clampLimit(value, def, max int) int {
	if value <= 0 {
		value = def
	}
	if value > max {
		value = max
	}
	return value
}
