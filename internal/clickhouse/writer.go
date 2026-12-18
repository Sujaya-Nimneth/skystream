package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"skystream/internal/model"
)

// SQL statements used by the typed writers. Column order matches
// deploy/clickhouse/init.sql.
const (
	InsertTelemetrySQL = `INSERT INTO telemetry_events
		(event_id, icao24, callsign, lat, lon, alt_baro_ft, on_ground, ground_speed_kt,
		 track_deg, vertical_rate_fpm, squawk, raw_json, event_time, ingested_at_ns,
		 persisted_at_ns, e2e_latency_ms)`

	InsertSchemaDriftSQL = `INSERT INTO schema_drift_events
		(drift_time, field_path, drift_kind, expected_type, observed_type, sample_value, occurrence_count)`

	InsertDLQSQL = `INSERT INTO dlq_events
		(failed_at, topic, kafka_partition, kafka_offset, consumer_group, error_category,
		 error_message, raw_payload, payload_bytes, truncated)`
)

// ErrWriterClosed is returned when Add is called after Close.
var ErrWriterClosed = errors.New("clickhouse writer: closed")

// Batch is the subset of driver.Batch used by the writer.
type Batch interface {
	Append(v ...any) error
	Send() error
	Abort() error
}

// BatchConn prepares insert batches. WrapConn adapts clickhouse.Conn.
type BatchConn interface {
	PrepareBatch(ctx context.Context, query string, opts ...driver.PrepareBatchOption) (Batch, error)
}

type connAdapter struct {
	conn clickhouse.Conn
}

// WrapConn adapts a native connection to BatchConn.
func WrapConn(conn clickhouse.Conn) BatchConn {
	return connAdapter{conn: conn}
}

func (a connAdapter) PrepareBatch(ctx context.Context, query string, opts ...driver.PrepareBatchOption) (Batch, error) {
	return a.conn.PrepareBatch(ctx, query, opts...)
}

// WriterConfig controls batching and retry behavior.
type WriterConfig[T any] struct {
	MaxRows       int
	FlushInterval time.Duration
	MaxRetries    int
	RetryBase     time.Duration
	RetryMax      time.Duration
	FlushTimeout  time.Duration

	Append  func(Batch, *T) error
	Prepare func(*T)
	OnFlush func(rows int, duration time.Duration, err error)
	OnRows  func(rows []T)
	Jitter  func(time.Duration) time.Duration
}

func (c *WriterConfig[T]) applyDefaults() {
	if c.MaxRows <= 0 {
		c.MaxRows = 2000
	}
	if c.FlushInterval <= 0 {
		c.FlushInterval = 500 * time.Millisecond
	}
	if c.MaxRetries < 0 {
		c.MaxRetries = 0
	}
	if c.RetryBase <= 0 {
		c.RetryBase = 100 * time.Millisecond
	}
	if c.RetryMax <= 0 {
		c.RetryMax = 2 * time.Second
	}
	if c.FlushTimeout <= 0 {
		c.FlushTimeout = 30 * time.Second
	}
	if c.Jitter == nil {
		c.Jitter = defaultJitter
	}
}

// Writer buffers rows and flushes when MaxRows is reached or FlushInterval
// elapses. Flush serializes sends, so a caller can use a successful Flush as a
// barrier before committing Kafka offsets.
type Writer[T any] struct {
	conn  BatchConn
	query string
	cfg   WriterConfig[T]

	mu     sync.Mutex
	buf    []T
	closed bool

	sendMu sync.Mutex

	stop      chan struct{}
	wg        sync.WaitGroup
	ticker    *time.Ticker
	closeOnce sync.Once
}

// NewWriter builds a writer and starts its flush timer.
func NewWriter[T any](conn BatchConn, query string, cfg WriterConfig[T]) (*Writer[T], error) {
	if conn == nil {
		return nil, errors.New("clickhouse writer: nil connection")
	}
	if query == "" {
		return nil, errors.New("clickhouse writer: empty query")
	}
	if cfg.Append == nil {
		return nil, errors.New("clickhouse writer: append function is required")
	}
	cfg.applyDefaults()

	w := &Writer[T]{
		conn:   conn,
		query:  query,
		cfg:    cfg,
		stop:   make(chan struct{}),
		ticker: time.NewTicker(cfg.FlushInterval),
	}
	w.wg.Add(1)
	go w.loop()
	return w, nil
}

// NewTelemetryWriter builds the telemetry_events writer.
func NewTelemetryWriter(conn BatchConn, cfg WriterConfig[model.TelemetryEvent]) (*Writer[model.TelemetryEvent], error) {
	cfg.Append = appendTelemetry
	return NewWriter(conn, InsertTelemetrySQL, cfg)
}

// NewSchemaDriftWriter builds the schema_drift_events writer.
func NewSchemaDriftWriter(conn BatchConn, cfg WriterConfig[model.SchemaDriftEvent]) (*Writer[model.SchemaDriftEvent], error) {
	cfg.Append = appendSchemaDrift
	return NewWriter(conn, InsertSchemaDriftSQL, cfg)
}

// NewDLQWriter builds the dlq_events writer.
func NewDLQWriter(conn BatchConn, cfg WriterConfig[model.DLQEvent]) (*Writer[model.DLQEvent], error) {
	cfg.Append = appendDLQ
	return NewWriter(conn, InsertDLQSQL, cfg)
}

// Add buffers a row. Reaching MaxRows triggers an immediate flush.
func (w *Writer[T]) Add(ctx context.Context, row T) error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return ErrWriterClosed
	}
	w.buf = append(w.buf, row)
	full := len(w.buf) >= w.cfg.MaxRows
	w.mu.Unlock()

	if full {
		return w.Flush(ctx)
	}
	return nil
}

// Flush sends every buffered row. On failure the rows are restored to the
// front of the buffer and the error is returned, so no row is dropped.
func (w *Writer[T]) Flush(ctx context.Context) error {
	w.sendMu.Lock()
	defer w.sendMu.Unlock()

	w.mu.Lock()
	rows := w.buf
	w.buf = nil
	w.mu.Unlock()

	if len(rows) == 0 {
		return nil
	}

	start := time.Now()
	sendCtx, cancel := context.WithTimeout(ctx, w.cfg.FlushTimeout)
	defer cancel()
	err := w.sendWithRetry(sendCtx, rows)
	if w.cfg.OnFlush != nil {
		w.cfg.OnFlush(len(rows), time.Since(start), err)
	}
	if err != nil {
		w.mu.Lock()
		w.buf = append(rows, w.buf...)
		w.mu.Unlock()
		return err
	}
	if w.cfg.OnRows != nil {
		w.cfg.OnRows(rows)
	}
	return nil
}

// Close stops the timer, flushes buffered rows, and rejects further Add calls.
func (w *Writer[T]) Close(ctx context.Context) error {
	w.closeOnce.Do(func() {
		w.ticker.Stop()
		close(w.stop)
		w.wg.Wait()
	})
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
	return w.Flush(ctx)
}

// Pending reports the number of buffered rows.
func (w *Writer[T]) Pending() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.buf)
}

func (w *Writer[T]) loop() {
	defer w.wg.Done()
	for {
		select {
		case <-w.stop:
			return
		case <-w.ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), w.cfg.FlushTimeout)
			_ = w.Flush(ctx)
			cancel()
		}
	}
}

func (w *Writer[T]) sendWithRetry(ctx context.Context, rows []T) error {
	attempts := w.cfg.MaxRetries + 1
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			if err := sleepCtx(ctx, w.backoff(attempt-1)); err != nil {
				return err
			}
		}
		if err := w.sendOnce(ctx, rows); err == nil {
			return nil
		} else {
			lastErr = err
		}
		if !isTransient(lastErr) {
			return lastErr
		}
	}
	return fmt.Errorf("clickhouse writer: %d attempts: %w", attempts, lastErr)
}

func (w *Writer[T]) sendOnce(ctx context.Context, rows []T) error {
	batch, err := w.conn.PrepareBatch(ctx, w.query)
	if err != nil {
		return err
	}
	for i := range rows {
		if w.cfg.Prepare != nil {
			w.cfg.Prepare(&rows[i])
		}
		if err := w.cfg.Append(batch, &rows[i]); err != nil {
			_ = batch.Abort()
			return err
		}
	}
	if err := batch.Send(); err != nil {
		_ = batch.Abort()
		return err
	}
	return nil
}

func (w *Writer[T]) backoff(attempt int) time.Duration {
	if attempt > 20 {
		attempt = 20
	}
	d := w.cfg.RetryBase << attempt
	if d > w.cfg.RetryMax {
		d = w.cfg.RetryMax
	}
	if w.cfg.Jitter != nil {
		d = w.cfg.Jitter(d)
	}
	if d < 0 {
		return 0
	}
	return d
}

func defaultJitter(d time.Duration) time.Duration {
	half := d / 2
	if half <= 0 {
		return d
	}
	return half + time.Duration(rand.Int63n(int64(half)+1))
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// isTransient reports whether retrying a failed insert can plausibly succeed.
func isTransient(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var chErr *clickhouse.Exception
	if errors.As(err, &chErr) {
		switch chErr.Code {
		case 159, 164, 202, 203, 209, 210, 241, 425, 999:
			return true
		default:
			return false
		}
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	// Unknown errors are treated as transient: the caller's retry budget bounds
	// the cost, and failing to retry risks silent data loss.
	return true
}

func appendTelemetry(batch Batch, e *model.TelemetryEvent) error {
	return batch.Append(
		e.EventID,
		e.ICAO24,
		nullableString(e.Callsign),
		nullableFloat64(e.Lat),
		nullableFloat64(e.Lon),
		nullableInt32(e.AltBaroFt),
		nullableBool(e.OnGround),
		nullableFloat64(e.GroundSpeedKt),
		nullableFloat64(e.TrackDeg),
		nullableInt32(e.VerticalRateFpm),
		nullableString(e.Squawk),
		string(e.RawJSON),
		e.EventTime,
		e.IngestedAtNS,
		e.PersistedAtNS,
		e.E2ELatencyMS,
	)
}

func appendSchemaDrift(batch Batch, e *model.SchemaDriftEvent) error {
	return batch.Append(
		e.DriftTime,
		e.FieldPath,
		string(e.Kind),
		e.ExpectedType,
		e.ObservedType,
		e.SampleValue,
		e.OccurrenceCount,
	)
}

func appendDLQ(batch Batch, e *model.DLQEvent) error {
	return batch.Append(
		e.FailedAt,
		e.Topic,
		e.Partition,
		e.Offset,
		e.ConsumerGroup,
		e.ErrorCategory,
		e.ErrorMessage,
		e.RawPayload,
		e.PayloadBytes,
		e.Truncated,
	)
}

func nullableString(v *string) any {
	if v == nil {
		return nil
	}
	return *v
}

func nullableFloat64(v *float64) any {
	if v == nil {
		return nil
	}
	return *v
}

func nullableInt32(v *int32) any {
	if v == nil {
		return nil
	}
	return *v
}

func nullableBool(v *bool) any {
	if v == nil {
		return nil
	}
	return *v
}
