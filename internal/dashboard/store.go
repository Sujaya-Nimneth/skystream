package dashboard

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// Summary is the KPI payload.
type Summary struct {
	LagAvailable    bool      `json:"lag_available"`
	ThroughputEPS   float64   `json:"throughput_eps"`
	LatencyP50MS    float64   `json:"latency_p50_ms"`
	LatencyP95MS    float64   `json:"latency_p95_ms"`
	LatencyP99MS    float64   `json:"latency_p99_ms"`
	MaxLatencyMS    float64   `json:"max_latency_ms"`
	TotalLag        int64     `json:"total_lag"`
	DLQErrorRatePct float64   `json:"dlq_error_rate_pct"`
	ActiveAircraft  uint64    `json:"active_aircraft"`
	EventsPersisted uint64    `json:"events_persisted_5m"`
	DLQEvents       uint64    `json:"dlq_events_5m"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// LatencyPoint is one minute of merged latency rollups.
type LatencyPoint struct {
	Minute time.Time `json:"minute"`
	P50    float64   `json:"p50_ms"`
	P95    float64   `json:"p95_ms"`
	P99    float64   `json:"p99_ms"`
	Events uint64    `json:"events"`
	EPS    float64   `json:"events_per_sec"`
}

// DriftEvent is one deduplicated schema-drift alert.
type DriftEvent struct {
	DriftTime       time.Time `json:"drift_time"`
	FieldPath       string    `json:"field_path"`
	Kind            string    `json:"drift_kind"`
	ExpectedType    string    `json:"expected_type"`
	ObservedType    string    `json:"observed_type"`
	SampleValue     string    `json:"sample_value"`
	OccurrenceCount uint64    `json:"occurrence_count"`
}

// DLQEvent is one dead-lettered record.
type DLQEvent struct {
	FailedAt      time.Time `json:"failed_at"`
	Topic         string    `json:"topic"`
	Partition     int32     `json:"partition"`
	Offset        int64     `json:"offset"`
	ErrorCategory string    `json:"error_category"`
	ErrorMessage  string    `json:"error_message"`
	RawPayload    string    `json:"raw_payload"`
	PayloadBytes  uint32    `json:"payload_bytes"`
	Truncated     bool      `json:"truncated"`
}

// AircraftStat is one aircraft in the busiest-aircraft table.
type AircraftStat struct {
	ICAO24    string    `json:"icao24"`
	Events    uint64    `json:"events"`
	LastSeen  time.Time `json:"last_seen"`
	AltBaroFt *int32    `json:"alt_baro_ft,omitempty"`
	OnGround  *bool     `json:"on_ground,omitempty"`
}

// FlightStats aggregates active traffic.
type FlightStats struct {
	Unknown        uint64         `json:"unknown"`
	ActiveAircraft uint64         `json:"active_aircraft"`
	OnGround       uint64         `json:"on_ground"`
	Airborne       uint64         `json:"airborne"`
	AvgAltitudeFt  float64        `json:"avg_altitude_ft"`
	Top            []AircraftStat `json:"top_aircraft"`
}

// Querier is the subset of clickhouse.Conn used by Store.
type Querier interface {
	Query(ctx context.Context, query string, args ...any) (driver.Rows, error)
}

// Store reads dashboard data from ClickHouse.
type Store struct {
	conn Querier
	now  func() time.Time
}

// NewStore builds a store backed by conn.
func NewStore(conn Querier) *Store {
	return &Store{conn: conn, now: time.Now}
}

// NewStoreWithClock injects a clock for tests.
func NewStoreWithClock(conn Querier, now func() time.Time) *Store {
	return &Store{conn: conn, now: now}
}

// Summary computes the KPI snapshot. TotalLag is filled by LiveSource.
func (s *Store) Summary(ctx context.Context) (Summary, error) {
	now := s.now()
	fiveMinutes := now.Add(-5 * time.Minute)

	var recent1m, recent5m, active uint64
	query, args := SummaryQuery(now)
	if err := s.scanOne(ctx, query, args, &recent1m, &recent5m, &active); err != nil {
		return Summary{}, fmt.Errorf("summary: %w", err)
	}

	var quantiles []float64
	var rollupEvents uint64
	var maxMS float64
	query, args = RollupQuery(fiveMinutes)
	if err := s.scanOne(ctx, query, args, &quantiles, &rollupEvents, &maxMS); err != nil {
		return Summary{}, fmt.Errorf("rollup: %w", err)
	}

	var dlqCount uint64
	query, args = DLQCountQuery(fiveMinutes)
	if err := s.scanOne(ctx, query, args, &dlqCount); err != nil {
		return Summary{}, fmt.Errorf("dlq count: %w", err)
	}

	summary := Summary{
		ThroughputEPS:   float64(recent1m) / 60,
		MaxLatencyMS:    finite(maxMS),
		DLQErrorRatePct: errorRate(recent5m, dlqCount),
		ActiveAircraft:  active,
		EventsPersisted: recent5m,
		DLQEvents:       dlqCount,
		UpdatedAt:       now,
	}
	if len(quantiles) >= 3 {
		summary.LatencyP50MS = finite(quantiles[0])
		summary.LatencyP95MS = finite(quantiles[1])
		summary.LatencyP99MS = finite(quantiles[2])
	}
	return summary, nil
}

// Latency returns merged per-minute points inside the window.
func (s *Store) Latency(ctx context.Context, window time.Duration) ([]LatencyPoint, error) {
	if window <= 0 {
		window = 15 * time.Minute
	}
	query, args := LatencyQuery(s.now().Add(-window))
	rows, err := s.conn.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("latency query: %w", err)
	}
	defer rows.Close()

	points := make([]LatencyPoint, 0, 64)
	for rows.Next() {
		var point LatencyPoint
		var quantiles []float64
		if err := rows.Scan(&point.Minute, &quantiles, &point.Events); err != nil {
			return nil, fmt.Errorf("latency scan: %w", err)
		}
		if len(quantiles) >= 3 {
			point.P50 = finite(quantiles[0])
			point.P95 = finite(quantiles[1])
			point.P99 = finite(quantiles[2])
		}
		point.EPS = float64(point.Events) / 60
		points = append(points, point)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("latency rows: %w", err)
	}
	return points, nil
}

// Drift returns recent drift alerts.
func (s *Store) Drift(ctx context.Context, limit int) ([]DriftEvent, error) {
	rows, err := s.conn.Query(ctx, DriftQuery(limit))
	if err != nil {
		return nil, fmt.Errorf("drift query: %w", err)
	}
	defer rows.Close()

	events := make([]DriftEvent, 0, clampLimit(limit, 50, 200))
	for rows.Next() {
		var event DriftEvent
		if err := rows.Scan(
			&event.DriftTime,
			&event.FieldPath,
			&event.Kind,
			&event.ExpectedType,
			&event.ObservedType,
			&event.SampleValue,
			&event.OccurrenceCount,
		); err != nil {
			return nil, fmt.Errorf("drift scan: %w", err)
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("drift rows: %w", err)
	}
	return events, nil
}

// DLQ returns recent dead-letter records.
func (s *Store) DLQ(ctx context.Context, limit int) ([]DLQEvent, error) {
	rows, err := s.conn.Query(ctx, DLQQuery(limit))
	if err != nil {
		return nil, fmt.Errorf("dlq query: %w", err)
	}
	defer rows.Close()

	events := make([]DLQEvent, 0, clampLimit(limit, 25, 100))
	for rows.Next() {
		var event DLQEvent
		if err := rows.Scan(
			&event.FailedAt,
			&event.Topic,
			&event.Partition,
			&event.Offset,
			&event.ErrorCategory,
			&event.ErrorMessage,
			&event.RawPayload,
			&event.PayloadBytes,
			&event.Truncated,
		); err != nil {
			return nil, fmt.Errorf("dlq scan: %w", err)
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("dlq rows: %w", err)
	}
	return events, nil
}

// FlightStats aggregates active aircraft over the last five minutes.
func (s *Store) FlightStats(ctx context.Context) (FlightStats, error) {
	cutoff := s.now().Add(-5 * time.Minute)
	var stats FlightStats
	var avg *float64

	query, args := FlightTotalsQuery(cutoff)
	if err := s.scanOne(ctx, query, args, &stats.ActiveAircraft, &stats.OnGround, &stats.Unknown, &avg); err != nil {
		return FlightStats{}, fmt.Errorf("flight totals: %w", err)
	}
	if avg != nil {
		stats.AvgAltitudeFt = finite(*avg)
	}
	stats.Airborne = stats.ActiveAircraft - stats.OnGround - stats.Unknown

	query, args = FlightTopQuery(cutoff, 10)
	rows, err := s.conn.Query(ctx, query, args...)
	if err != nil {
		return FlightStats{}, fmt.Errorf("flight top query: %w", err)
	}
	defer rows.Close()

	stats.Top = make([]AircraftStat, 0, 10)
	for rows.Next() {
		var stat AircraftStat
		if err := rows.Scan(&stat.ICAO24, &stat.Events, &stat.LastSeen, &stat.AltBaroFt, &stat.OnGround); err != nil {
			return FlightStats{}, fmt.Errorf("flight top scan: %w", err)
		}
		stats.Top = append(stats.Top, stat)
	}
	if err := rows.Err(); err != nil {
		return FlightStats{}, fmt.Errorf("flight top rows: %w", err)
	}
	return stats, nil
}

func (s *Store) scanOne(ctx context.Context, query string, args []any, dest ...any) error {
	rows, err := s.conn.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return err
		}
		return nil
	}
	if err := rows.Scan(dest...); err != nil {
		return err
	}
	return rows.Err()
}

func finite(value float64) float64 {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return 0
	}
	return value
}

func errorRate(events, dlq uint64) float64 {
	total := events + dlq
	if total == 0 {
		return 0
	}
	return float64(dlq) / float64(total) * 100
}

// LagSummary is the consumer-group lag view.
type LagSummary struct {
	Group      string         `json:"group"`
	TotalLag   int64          `json:"total_lag"`
	Partitions []PartitionLag `json:"partitions"`
	UpdatedAt  time.Time      `json:"updated_at"`
}

// PartitionLag is lag for one topic partition.
type PartitionLag struct {
	Topic         string `json:"topic"`
	Partition     int32  `json:"partition"`
	CurrentOffset int64  `json:"current_offset"`
	EndOffset     int64  `json:"end_offset"`
	Lag           int64  `json:"lag"`
}

// StreamPayload is the one-second SSE frame.
type StreamPayload struct {
	Summary Summary        `json:"summary"`
	Latency []LatencyPoint `json:"latency"`
	Drift   []DriftEvent   `json:"drift"`
	DLQ     []DLQEvent     `json:"dlq"`
	Flights FlightStats    `json:"flights"`
	SentAt  time.Time      `json:"sent_at"`
}

// LagProvider supplies live consumer-group lag.
type LagProvider interface {
	GroupLag(ctx context.Context) (LagSummary, error)
}

// LiveSource combines ClickHouse reads with Kafka lag.
type LiveSource struct {
	store  *Store
	lag    LagProvider
	logger *slog.Logger
}

// NewLiveSource builds the dashboard data source.
func NewLiveSource(store *Store, lag LagProvider, logger *slog.Logger) *LiveSource {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &LiveSource{store: store, lag: lag, logger: logger}
}

// Summary returns KPI data plus total consumer lag.
func (l *LiveSource) Summary(ctx context.Context) (Summary, error) {
	summary, err := l.store.Summary(ctx)
	if err != nil {
		return Summary{}, err
	}
	if l.lag != nil {
		lag, err := l.lag.GroupLag(ctx)
		if err != nil {
			l.logger.Warn("consumer lag unavailable", "error", err)
		} else {
			summary.LagAvailable = true
			summary.TotalLag = lag.TotalLag
		}
	}
	return summary, nil
}

// Latency delegates to the store.
func (l *LiveSource) Latency(ctx context.Context, window time.Duration) ([]LatencyPoint, error) {
	return l.store.Latency(ctx, window)
}

// Drift delegates to the store.
func (l *LiveSource) Drift(ctx context.Context, limit int) ([]DriftEvent, error) {
	return l.store.Drift(ctx, limit)
}

// DLQ delegates to the store.
func (l *LiveSource) DLQ(ctx context.Context, limit int) ([]DLQEvent, error) {
	return l.store.DLQ(ctx, limit)
}

// FlightStats delegates to the store.
func (l *LiveSource) FlightStats(ctx context.Context) (FlightStats, error) {
	return l.store.FlightStats(ctx)
}
