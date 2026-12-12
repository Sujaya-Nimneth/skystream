package dashboard

import (
	"math"
	"strings"
	"testing"
	"time"
)

func TestSummaryQuery(t *testing.T) {
	now := time.Unix(1700000000, 0)
	query, args := SummaryQuery(now)
	for _, want := range []string{"skystream.telemetry_events", "countIf", "uniqExactIf"} {
		if !strings.Contains(query, want) {
			t.Errorf("query missing %q", want)
		}
	}
	if len(args) != 4 {
		t.Fatalf("args = %d, want 4", len(args))
	}
	if args[0].(int64) != now.Add(-time.Minute).UnixNano() {
		t.Errorf("recent cutoff = %v", args[0])
	}
	if args[3].(int64) != now.Add(-5*time.Minute).UnixNano() {
		t.Errorf("window cutoff = %v", args[3])
	}
}

func TestRollupAndDLQQueries(t *testing.T) {
	cutoff := time.Unix(1700000000, 0)
	query, args := RollupQuery(cutoff)
	for _, want := range []string{"latency_rollups_1m", "quantilesTDigestMerge", "countMerge", "maxMerge"} {
		if !strings.Contains(query, want) {
			t.Errorf("rollup query missing %q", want)
		}
	}
	if len(args) != 1 || args[0].(time.Time) != cutoff {
		t.Errorf("rollup args = %v", args)
	}

	query, args = DLQCountQuery(cutoff)
	if !strings.Contains(query, "skystream.dlq_events") || len(args) != 1 {
		t.Errorf("dlq count = %q %v", query, args)
	}
}

func TestLatencyQuery(t *testing.T) {
	cutoff := time.Unix(1700000000, 0)
	query, args := LatencyQuery(cutoff)
	for _, want := range []string{"GROUP BY minute", "ORDER BY minute", "latency_rollups_1m"} {
		if !strings.Contains(query, want) {
			t.Errorf("latency query missing %q", want)
		}
	}
	if len(args) != 1 || args[0].(time.Time) != cutoff {
		t.Errorf("latency args = %v", args)
	}
}

func TestDriftAndDLQLimits(t *testing.T) {
	if got := DriftQuery(50); !strings.Contains(got, "LIMIT 50") {
		t.Errorf("drift query = %q", got)
	}
	if got := DriftQuery(0); !strings.Contains(got, "LIMIT 50") {
		t.Errorf("drift default = %q", got)
	}
	if got := DriftQuery(9999); !strings.Contains(got, "LIMIT 200") {
		t.Errorf("drift clamp = %q", got)
	}
	if got := DLQQuery(25); !strings.Contains(got, "LIMIT 25") {
		t.Errorf("dlq query = %q", got)
	}
	if got := DLQQuery(-1); !strings.Contains(got, "LIMIT 25") {
		t.Errorf("dlq default = %q", got)
	}
	if got := DLQQuery(9999); !strings.Contains(got, "LIMIT 100") {
		t.Errorf("dlq clamp = %q", got)
	}
}

func TestFlightQueries(t *testing.T) {
	cutoff := time.Unix(1700000000, 0)
	query, args := FlightTotalsQuery(cutoff)
	for _, want := range []string{"count(DISTINCT icao24)", "avgOrNull", "countIf(on_ground"} {
		if !strings.Contains(query, want) {
			t.Errorf("flight totals missing %q", want)
		}
	}
	if len(args) != 1 {
		t.Errorf("flight totals args = %v", args)
	}

	query, args = FlightTopQuery(cutoff, 10)
	for _, want := range []string{"argMax(alt_baro_ft", "GROUP BY icao24", "LIMIT 10"} {
		if !strings.Contains(query, want) {
			t.Errorf("flight top missing %q", want)
		}
	}
	if len(args) != 1 {
		t.Errorf("flight top args = %v", args)
	}
}

func TestFinite(t *testing.T) {
	if got := finite(math.NaN()); got != 0 {
		t.Errorf("NaN -> %v", got)
	}
	if got := finite(math.Inf(1)); got != 0 {
		t.Errorf("Inf -> %v", got)
	}
	if got := finite(12.5); got != 12.5 {
		t.Errorf("finite -> %v", got)
	}
}
