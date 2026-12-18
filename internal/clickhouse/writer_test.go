package clickhouse

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"skystream/internal/model"
)

type fakeBatch struct {
	conn    *fakeConn
	rows    [][]any
	aborted bool
}

func (b *fakeBatch) Append(v ...any) error {
	b.conn.mu.Lock()
	defer b.conn.mu.Unlock()
	if b.conn.appendErr != nil {
		return b.conn.appendErr
	}
	b.rows = append(b.rows, append([]any(nil), v...))
	return nil
}

func (b *fakeBatch) Send() error {
	b.conn.mu.Lock()
	defer b.conn.mu.Unlock()
	b.conn.attempts++
	if b.conn.failSends > 0 {
		b.conn.failSends--
		return b.conn.sendErr
	}
	b.conn.sent = append(b.conn.sent, b.rows...)
	b.conn.batches++
	return nil
}

func (b *fakeBatch) Abort() error {
	b.conn.mu.Lock()
	defer b.conn.mu.Unlock()
	b.aborted = true
	return nil
}

type fakeConn struct {
	mu         sync.Mutex
	attempts   int
	batches    int
	failSends  int
	sendErr    error
	appendErr  error
	prepareErr error
	sent       [][]any
	queries    []string
}

func (f *fakeConn) PrepareBatch(_ context.Context, query string, _ ...driver.PrepareBatchOption) (Batch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queries = append(f.queries, query)
	if f.prepareErr != nil {
		return nil, f.prepareErr
	}
	return &fakeBatch{conn: f}, nil
}

func (f *fakeConn) stats() (attempts, batches, rows int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.attempts, f.batches, len(f.sent)
}

func sampleEvent(id string) model.TelemetryEvent {
	return model.TelemetryEvent{
		EventID:      id,
		ICAO24:       "a1b2c3",
		RawJSON:      []byte(`{"hex":"a1b2c3"}`),
		EventTime:    time.Unix(1700000000, 0),
		IngestedAtNS: 1700000000000000000,
	}
}

func testWriter(t *testing.T, conn BatchConn, cfg WriterConfig[model.TelemetryEvent]) *Writer[model.TelemetryEvent] {
	t.Helper()
	cfg.FlushInterval = maxDuration(cfg.FlushInterval, time.Hour)
	if cfg.Jitter == nil {
		cfg.Jitter = func(d time.Duration) time.Duration { return d }
	}
	w, err := NewTelemetryWriter(conn, cfg)
	if err != nil {
		t.Fatalf("NewTelemetryWriter: %v", err)
	}
	return w
}

func maxDuration(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}

func TestWriterSizeFlush(t *testing.T) {
	conn := &fakeConn{}
	w := testWriter(t, conn, WriterConfig[model.TelemetryEvent]{MaxRows: 2, MaxRetries: 0})
	defer w.Close(context.Background())

	ctx := context.Background()
	if err := w.Add(ctx, sampleEvent("one")); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if attempts, batches, _ := conn.stats(); attempts != 0 || batches != 0 {
		t.Fatalf("flushed before reaching max rows")
	}
	if err := w.Add(ctx, sampleEvent("two")); err != nil {
		t.Fatalf("Add: %v", err)
	}
	attempts, batches, rows := conn.stats()
	if attempts != 1 || batches != 1 || rows != 2 {
		t.Fatalf("attempts/batches/rows = %d/%d/%d", attempts, batches, rows)
	}
	if got := conn.sent[0][0]; got != "one" {
		t.Errorf("first row id = %v", got)
	}
	if got := conn.sent[1][0]; got != "two" {
		t.Errorf("second row id = %v", got)
	}
}

func TestWriterTimerFlush(t *testing.T) {
	conn := &fakeConn{}
	w, err := NewTelemetryWriter(conn, WriterConfig[model.TelemetryEvent]{
		MaxRows:       100,
		FlushInterval: 10 * time.Millisecond,
		MaxRetries:    0,
	})
	if err != nil {
		t.Fatalf("NewTelemetryWriter: %v", err)
	}
	defer w.Close(context.Background())

	if err := w.Add(context.Background(), sampleEvent("timer")); err != nil {
		t.Fatalf("Add: %v", err)
	}
	waitFor(t, func() bool {
		_, batches, _ := conn.stats()
		return batches == 1
	})
	if _, _, rows := conn.stats(); rows != 1 {
		t.Errorf("rows = %d, want 1", rows)
	}
}

func TestWriterRetriesTransientErrors(t *testing.T) {
	conn := &fakeConn{failSends: 2, sendErr: errors.New("temporarily unavailable")}
	w := testWriter(t, conn, WriterConfig[model.TelemetryEvent]{
		MaxRows:    1,
		MaxRetries: 3,
		RetryBase:  time.Millisecond,
		RetryMax:   2 * time.Millisecond,
	})
	defer w.Close(context.Background())

	if err := w.Add(context.Background(), sampleEvent("retry")); err != nil {
		t.Fatalf("Add: %v", err)
	}
	attempts, batches, rows := conn.stats()
	if attempts != 3 || batches != 1 || rows != 1 {
		t.Fatalf("attempts/batches/rows = %d/%d/%d, want 3/1/1", attempts, batches, rows)
	}
}

func TestWriterDoesNotRetryPermanentError(t *testing.T) {
	conn := &fakeConn{failSends: 10, sendErr: context.Canceled}
	w := testWriter(t, conn, WriterConfig[model.TelemetryEvent]{
		MaxRows:    1,
		MaxRetries: 5,
		RetryBase:  time.Millisecond,
	})
	defer w.Close(context.Background())

	if err := w.Add(context.Background(), sampleEvent("permanent")); !errors.Is(err, context.Canceled) {
		t.Fatalf("Add error = %v, want context.Canceled", err)
	}
	if attempts, _, _ := conn.stats(); attempts != 1 {
		t.Errorf("attempts = %d, want 1", attempts)
	}
	if got := w.Pending(); got != 1 {
		t.Fatalf("pending = %d, want the failed row restored", got)
	}

	conn.mu.Lock()
	conn.failSends = 0
	conn.mu.Unlock()
	if err := w.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if got := w.Pending(); got != 0 {
		t.Errorf("pending after retry = %d", got)
	}
}

func TestWriterBoundedRetryFailsCleanly(t *testing.T) {
	conn := &fakeConn{failSends: 100, sendErr: errors.New("still down")}
	w := testWriter(t, conn, WriterConfig[model.TelemetryEvent]{
		MaxRows:    1,
		MaxRetries: 2,
		RetryBase:  time.Millisecond,
	})
	defer w.Close(context.Background())

	if err := w.Add(context.Background(), sampleEvent("bounded")); err == nil {
		t.Fatal("expected failure after retry budget")
	}
	if attempts, _, _ := conn.stats(); attempts != 3 {
		t.Errorf("attempts = %d, want 3", attempts)
	}
	if got := w.Pending(); got != 1 {
		t.Errorf("pending = %d, want 1", got)
	}
}

func TestWriterCloseFlushesRemaining(t *testing.T) {
	conn := &fakeConn{}
	w := testWriter(t, conn, WriterConfig[model.TelemetryEvent]{MaxRows: 100, MaxRetries: 0})
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		if err := w.Add(ctx, sampleEvent(string(rune('a'+i)))); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	if err := w.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, batches, rows := conn.stats(); batches != 1 || rows != 5 {
		t.Fatalf("batches/rows = %d/%d, want 1/5", batches, rows)
	}
	if err := w.Add(ctx, sampleEvent("late")); !errors.Is(err, ErrWriterClosed) {
		t.Errorf("Add after close = %v, want ErrWriterClosed", err)
	}
}

func TestWriterConcurrentAddsLoseNothing(t *testing.T) {
	conn := &fakeConn{}
	w, err := NewWriter[int](conn, "INSERT INTO t", WriterConfig[int]{
		MaxRows:       17,
		FlushInterval: 5 * time.Millisecond,
		MaxRetries:    0,
		Append: func(b Batch, v *int) error {
			return b.Append(*v)
		},
		Jitter: func(d time.Duration) time.Duration { return d },
	})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	const workers, perWorker = 8, 1000
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				if err := w.Add(context.Background(), i); err != nil {
					t.Errorf("Add: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if err := w.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	_, _, rows := conn.stats()
	if rows != workers*perWorker {
		t.Errorf("persisted rows = %d, want %d", rows, workers*perWorker)
	}
}

func TestWriterCallbacks(t *testing.T) {
	conn := &fakeConn{}
	var flushedRows int
	var flushedErr error
	var observed []model.TelemetryEvent
	w := testWriter(t, conn, WriterConfig[model.TelemetryEvent]{
		MaxRows: 2,
		OnFlush: func(rows int, _ time.Duration, err error) {
			flushedRows = rows
			flushedErr = err
		},
		OnRows: func(rows []model.TelemetryEvent) {
			observed = append(observed, rows...)
		},
	})
	defer w.Close(context.Background())

	ctx := context.Background()
	w.Add(ctx, sampleEvent("one"))
	w.Add(ctx, sampleEvent("two"))

	if flushedRows != 2 || flushedErr != nil {
		t.Errorf("OnFlush = %d/%v", flushedRows, flushedErr)
	}
	if len(observed) != 2 {
		t.Errorf("OnRows = %d rows", len(observed))
	}
}

func TestNewWriterValidation(t *testing.T) {
	conn := &fakeConn{}
	if _, err := NewWriter[int](nil, "q", WriterConfig[int]{Append: func(Batch, *int) error { return nil }}); err == nil {
		t.Error("expected nil connection error")
	}
	if _, err := NewWriter[int](conn, "", WriterConfig[int]{Append: func(Batch, *int) error { return nil }}); err == nil {
		t.Error("expected empty query error")
	}
	if _, err := NewWriter[int](conn, "q", WriterConfig[int]{}); err == nil {
		t.Error("expected nil append error")
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met before deadline")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestNoAcknowledgementOnFailure(t *testing.T) {
	conn := &fakeConn{failSends: 1, sendErr: errors.New("unavailable")}
	acknowledged := 0
	w := testWriter(t, conn, WriterConfig[model.TelemetryEvent]{MaxRows: 1, OnRows: func(rows []model.TelemetryEvent) { acknowledged += len(rows) }})
	ctx := context.Background()
	if err := w.Add(ctx, sampleEvent("one")); err == nil || acknowledged != 0 {
		t.Fatal(err, acknowledged)
	}
	if err := w.Close(ctx); err != nil || acknowledged != 1 {
		t.Fatal(err, acknowledged)
	}
}
