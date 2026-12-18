package processor

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"skystream/internal/adsb"
	"skystream/internal/metrics"
	"skystream/internal/model"
	"skystream/internal/schema"
)

const (
	validRaw = `{"hex":"a1b2c3","lat":51.1,"lon":-0.2,"alt_baro":1000,"gs":100,"track":270}`
	driftRaw = `{"hex":"a1b2c3","lat":51.1,"lon":-0.2,"alt_baro":1000,"gs":100,"surprise":1}`
	badRaw   = `{"hex":`
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

type fakeTelemetry struct {
	mu       sync.Mutex
	rows     []model.TelemetryEvent
	addErr   error
	flushErr error
	flushes  int
}

func (f *fakeTelemetry) Add(_ context.Context, event model.TelemetryEvent) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.addErr != nil {
		return f.addErr
	}
	f.rows = append(f.rows, event)
	return nil
}

func (f *fakeTelemetry) Flush(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.flushes++
	return f.flushErr
}

func (f *fakeTelemetry) setFlushErr(err error) {
	f.mu.Lock()
	f.flushErr = err
	f.mu.Unlock()
}

func (f *fakeTelemetry) snapshot() ([]model.TelemetryEvent, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]model.TelemetryEvent(nil), f.rows...), f.flushes
}

type fakeDrift struct {
	mu       sync.Mutex
	rows     []model.SchemaDriftEvent
	flushErr error
}

func (f *fakeDrift) Add(_ context.Context, event model.SchemaDriftEvent) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rows = append(f.rows, event)
	return nil
}

func (f *fakeDrift) Flush(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.flushErr
}

func (f *fakeDrift) snapshot() []model.SchemaDriftEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]model.SchemaDriftEvent(nil), f.rows...)
}

type fakeDLQ struct {
	mu       sync.Mutex
	rows     []model.DLQEvent
	flushErr error
}

func (f *fakeDLQ) Add(_ context.Context, event model.DLQEvent) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rows = append(f.rows, event)
	return nil
}

func (f *fakeDLQ) Flush(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.flushErr
}

func (f *fakeDLQ) snapshot() []model.DLQEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]model.DLQEvent(nil), f.rows...)
}

type message struct {
	topic string
	key   string
	value []byte
}

type fakePublisher struct {
	mu   sync.Mutex
	msgs []message
	err  error
}

func (f *fakePublisher) PublishTo(_ context.Context, topic, key string, value []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.msgs = append(f.msgs, message{topic: topic, key: key, value: append([]byte(nil), value...)})
	return nil
}

func (f *fakePublisher) Flush(context.Context) error { return nil }
func (f *fakePublisher) snapshot() []message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]message(nil), f.msgs...)
}

type fakeCommitter struct {
	mu      sync.Mutex
	calls   int
	offsets map[int32]int64
	err     error
}

func (f *fakeCommitter) Commit(_ context.Context, offsets map[int32]int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return f.err
	}
	if f.offsets == nil {
		f.offsets = make(map[int32]int64)
	}
	for partition, offset := range offsets {
		f.offsets[partition] = offset
	}
	return nil
}

func (f *fakeCommitter) snapshot() (int, map[int32]int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[int32]int64, len(f.offsets))
	for k, v := range f.offsets {
		out[k] = v
	}
	return f.calls, out
}

func (f *fakeCommitter) setErr(err error) {
	f.mu.Lock()
	f.err = err
	f.mu.Unlock()
}

type harness struct {
	clock     *fakeClock
	telemetry *fakeTelemetry
	drift     *fakeDrift
	dlq       *fakeDLQ
	publisher *fakePublisher
	committer *fakeCommitter
}

func newHarness(t *testing.T, window time.Duration) (*Processor, *harness) {
	t.Helper()
	contract, err := schema.DefaultContract()
	if err != nil {
		t.Fatalf("DefaultContract: %v", err)
	}
	detector, err := schema.NewDetector(contract, schema.DetectorOptions{})
	if err != nil {
		t.Fatalf("NewDetector: %v", err)
	}
	clock := &fakeClock{t: time.Unix(1700000000, 0)}
	h := &harness{
		clock:     clock,
		telemetry: &fakeTelemetry{},
		drift:     &fakeDrift{},
		dlq:       &fakeDLQ{},
		publisher: &fakePublisher{},
		committer: &fakeCommitter{},
	}
	p, err := New(Config{
		ConsumerGroup: "test-group",
		DriftTopic:    "telemetry.schema_drift",
		DLQTopic:      "telemetry.dlq",
		Detector:      detector,
		Normalizer:    schema.NewNormalizer(contract, true),
		Deduplicator:  schema.NewDeduplicator(window),
		Sinks: Sinks{
			Telemetry: h.telemetry,
			Drift:     h.drift,
			DLQ:       h.dlq,
		},
		Publisher: h.publisher,
		Committer: h.committer,
		Metrics:   metrics.New(),
		Now:       clock.Now,
	})
	if err != nil {
		t.Fatalf("processor.New: %v", err)
	}
	return p, h
}

func envelope(t *testing.T, raw string, ingestedAt time.Time) []byte {
	t.Helper()
	eventID := model.DeterministicEventID("legacy", "a1b2c3", ingestedAt, []byte(raw))
	blob, err := json.Marshal(adsb.TelemetryEnvelope{
		EventID:      eventID,
		ICAO24:       "a1b2c3",
		Source:       "test",
		IngestedAtNS: ingestedAt.UnixNano(),
		EventTimeNS:  ingestedAt.UnixNano(),
		RawPayload:   []byte(raw),
	})
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return blob
}

func record(partition int32, offset int64, value []byte) Record {
	return Record{
		Timestamp: time.Unix(1700000000, 0),
		Topic:     "telemetry.raw",
		Partition: partition,
		Offset:    offset,
		Key:       []byte("a1b2c3"),
		Value:     value,
	}
}

func TestProcessBatchCommitsAfterFlush(t *testing.T) {
	p, h := newHarness(t, time.Minute)
	at := h.clock.Now()

	if err := p.ProcessBatch(context.Background(), []Record{record(0, 5, envelope(t, validRaw, at))}); err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}

	rows, flushes := h.telemetry.snapshot()
	if len(rows) != 1 || flushes != 1 {
		t.Fatalf("rows/flushes = %d/%d", len(rows), flushes)
	}
	if rows[0].ICAO24 != "a1b2c3" || rows[0].EventID != model.DeterministicEventID("legacy", "a1b2c3", at, []byte(validRaw)) {
		t.Errorf("event = %+v", rows[0])
	}
	if rows[0].IngestedAtNS != at.UnixNano() {
		t.Errorf("ingested_at_ns = %d", rows[0].IngestedAtNS)
	}

	calls, offsets := h.committer.snapshot()
	if calls != 1 || offsets[0] != 6 {
		t.Fatalf("commit calls/offsets = %d/%v", calls, offsets)
	}
}

func TestSinkFailureBlocksCommit(t *testing.T) {
	p, h := newHarness(t, time.Minute)
	at := h.clock.Now()
	h.telemetry.setFlushErr(errors.New("clickhouse down"))

	err := p.ProcessBatch(context.Background(), []Record{record(0, 0, envelope(t, validRaw, at))})
	if err == nil {
		t.Fatal("expected flush failure")
	}
	if calls, _ := h.committer.snapshot(); calls != 0 {
		t.Fatalf("commit called %d times despite sink failure", calls)
	}

	h.telemetry.setFlushErr(nil)
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	calls, offsets := h.committer.snapshot()
	if calls != 1 || offsets[0] != 1 {
		t.Fatalf("after recovery calls/offsets = %d/%v", calls, offsets)
	}
}

func TestPoisonPillDoesNotBlockValidRecords(t *testing.T) {
	p, h := newHarness(t, time.Minute)
	at := h.clock.Now()

	records := []Record{
		record(0, 0, envelope(t, badRaw, at)),
		record(0, 1, envelope(t, validRaw, at)),
	}
	if err := p.ProcessBatch(context.Background(), records); err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}

	rows, _ := h.telemetry.snapshot()
	if len(rows) != 1 || rows[0].ICAO24 != "a1b2c3" {
		t.Errorf("telemetry rows = %d", len(rows))
	}
	dlq := h.dlq.snapshot()
	if len(dlq) != 1 || dlq[0].ErrorCategory != "malformed_json" {
		t.Errorf("dlq = %+v", dlq)
	}
	if dlq[0].Partition != 0 || dlq[0].Offset != 0 || dlq[0].PayloadBytes == 0 {
		t.Errorf("dlq metadata = %+v", dlq[0])
	}

	msgs := h.publisher.snapshot()
	if len(msgs) != 1 || msgs[0].topic != "telemetry.dlq" || msgs[0].key != "a1b2c3" {
		t.Errorf("published = %+v", msgs)
	}
	if calls, offsets := h.committer.snapshot(); calls != 1 || offsets[0] != 2 {
		t.Errorf("commit calls/offsets = %d/%v", calls, offsets)
	}
}

func TestDriftAlertsDeduplicated(t *testing.T) {
	p, h := newHarness(t, time.Millisecond)
	at := h.clock.Now()

	if err := p.ProcessBatch(context.Background(), []Record{record(0, 0, envelope(t, driftRaw, at))}); err != nil {
		t.Fatalf("first batch: %v", err)
	}
	if rows := h.drift.snapshot(); len(rows) != 0 {
		t.Fatalf("drift alert emitted inside the window")
	}

	h.clock.Advance(2 * time.Millisecond)
	if err := p.ProcessBatch(context.Background(), []Record{record(0, 1, envelope(t, driftRaw, h.clock.Now()))}); err != nil {
		t.Fatalf("second batch: %v", err)
	}

	rows := h.drift.snapshot()
	if len(rows) != 1 {
		t.Fatalf("drift rows = %d, want 1", len(rows))
	}
	if rows[0].FieldPath != "surprise" || rows[0].Kind != model.DriftNewField || rows[0].OccurrenceCount != 1 {
		t.Errorf("drift row = %+v", rows[0])
	}
	var published []message
	for _, msg := range h.publisher.snapshot() {
		if msg.topic == "telemetry.schema_drift" {
			published = append(published, msg)
		}
	}
	if len(published) != 1 || published[0].key != "surprise" {
		t.Errorf("drift published = %+v", published)
	}

	telemetry, _ := h.telemetry.snapshot()
	if len(telemetry) != 2 {
		t.Errorf("drifted records should still persist, got %d", len(telemetry))
	}
}

func TestShutdownDrainsPendingDriftAlerts(t *testing.T) {
	p, h := newHarness(t, time.Minute)
	at := h.clock.Now()

	if err := p.ProcessBatch(context.Background(), []Record{record(0, 0, envelope(t, driftRaw, at))}); err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}
	if rows := h.drift.snapshot(); len(rows) != 0 {
		t.Fatalf("unexpected early alert")
	}

	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if rows := h.drift.snapshot(); len(rows) != 1 {
		t.Errorf("drift rows after shutdown = %d", len(rows))
	}
}

func TestShutdownCommitsAfterCommitFailure(t *testing.T) {
	p, h := newHarness(t, time.Minute)
	h.committer.setErr(errors.New("broker unavailable"))

	err := p.ProcessBatch(context.Background(), []Record{record(0, 3, envelope(t, validRaw, h.clock.Now()))})
	if err == nil {
		t.Fatal("expected commit failure")
	}

	h.committer.setErr(nil)
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	calls, offsets := h.committer.snapshot()
	if calls != 2 || offsets[0] != 4 {
		t.Fatalf("calls/offsets = %d/%v", calls, offsets)
	}
}

func TestOnRevokedFlushesAndCommits(t *testing.T) {
	p, h := newHarness(t, time.Minute)
	h.committer.setErr(errors.New("broker unavailable"))
	if err := p.ProcessBatch(context.Background(), []Record{record(1, 9, envelope(t, validRaw, h.clock.Now()))}); err == nil {
		t.Fatal("expected commit failure")
	}

	h.committer.setErr(nil)
	if err := p.OnRevoked(context.Background()); err != nil {
		t.Fatalf("OnRevoked: %v", err)
	}
	_, offsets := h.committer.snapshot()
	if offsets[1] != 10 {
		t.Errorf("offsets = %v", offsets)
	}
}

func TestOnRevokedSinkFailureBlocksCommit(t *testing.T) {
	p, h := newHarness(t, time.Minute)
	h.committer.setErr(errors.New("broker unavailable"))
	if err := p.ProcessBatch(context.Background(), []Record{record(0, 0, envelope(t, validRaw, h.clock.Now()))}); err == nil {
		t.Fatal("expected commit failure")
	}
	h.committer.setErr(nil)
	h.telemetry.setFlushErr(errors.New("clickhouse down"))

	if err := p.OnRevoked(context.Background()); err == nil {
		t.Fatal("expected flush failure during revoke")
	}
	if calls, _ := h.committer.snapshot(); calls != 1 {
		t.Errorf("commit calls = %d, want only the failed attempt", calls)
	}
}

func TestBarePayloadAccepted(t *testing.T) {
	p, h := newHarness(t, time.Minute)
	if err := p.ProcessBatch(context.Background(), []Record{record(0, 0, []byte(validRaw))}); err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}
	if rows, _ := h.telemetry.snapshot(); len(rows) != 1 {
		t.Errorf("rows = %d", len(rows))
	}
}

func TestConcurrentBatches(t *testing.T) {
	p, h := newHarness(t, time.Minute)
	at := h.clock.Now()

	const workers = 8
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(partition int32) {
			defer wg.Done()
			records := []Record{record(partition, 0, envelope(t, validRaw, at))}
			if err := p.ProcessBatch(context.Background(), records); err != nil {
				t.Errorf("ProcessBatch: %v", err)
			}
		}(int32(w))
	}
	wg.Wait()

	rows, _ := h.telemetry.snapshot()
	if len(rows) != workers {
		t.Errorf("rows = %d, want %d", len(rows), workers)
	}
	_, offsets := h.committer.snapshot()
	if len(offsets) != workers {
		t.Errorf("committed partitions = %d, want %d", len(offsets), workers)
	}
	for partition := int32(0); partition < workers; partition++ {
		if offsets[partition] != 1 {
			t.Errorf("partition %d offset = %d", partition, offsets[partition])
		}
	}
}

func TestRejectsAbsurdEnvelopeTimestamps(t *testing.T) {
	p, h := newHarness(t, time.Minute)
	at := h.clock.Now()
	blob, err := json.Marshal(adsb.TelemetryEnvelope{
		EventID:      model.DeterministicEventID("legacy", "a1b2c3", at, []byte(validRaw)),
		ICAO24:       "a1b2c3",
		Source:       "test",
		IngestedAtNS: math.MaxInt64,
		EventTimeNS:  math.MaxInt64,
		RawPayload:   []byte(validRaw),
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := p.ProcessBatch(context.Background(), []Record{record(0, 0, blob)}); err != nil {
		t.Fatalf("ProcessBatch: %v", err)
	}
	rows, _ := h.telemetry.snapshot()
	if len(rows) != 1 {
		t.Fatalf("rows = %d", len(rows))
	}
	if rows[0].IngestedAtNS != at.UnixNano() {
		t.Errorf("ingested_at_ns = %d, want %d", rows[0].IngestedAtNS, at.UnixNano())
	}
	if rows[0].EventTime.UnixNano() != at.UnixNano() {
		t.Errorf("event_time = %v, want %v", rows[0].EventTime, at)
	}
}

type failedDelivery struct{ fakePublisher }

func (*failedDelivery) Flush(context.Context) error { return errors.New("late rejection") }

func TestDeferredFailureBlocksAllCommitPaths(t *testing.T) {
	p, h := newHarness(t, time.Second)
	p.cfg.Publisher = &failedDelivery{}
	ctx := context.Background()
	if p.ProcessBatch(ctx, []Record{record(0, 0, []byte(badRaw))}) == nil || p.OnRevoked(ctx) == nil || p.Shutdown(ctx) == nil {
		t.Fatal("ignored deferred failure")
	}
	if calls, _ := h.committer.snapshot(); calls != 0 {
		t.Fatal("committed failed delivery")
	}
}

func TestReplayIdentity(t *testing.T) {
	p, h := newHarness(t, time.Second)
	r := record(0, 1, []byte(validRaw))
	r.Timestamp = h.clock.Now()
	for _, offset := range []int64{1, 1, 2} {
		r.Offset = offset
		if err := p.ProcessBatch(context.Background(), []Record{r}); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(time.Minute)
	}
	rows, _ := h.telemetry.snapshot()
	if len(rows) != 3 || rows[0].EventID != rows[1].EventID || !rows[0].EventTime.Equal(rows[1].EventTime) || rows[1].EventID == rows[2].EventID {
		t.Fatal(rows)
	}
}

func TestLostPartitionCannotCommit(t *testing.T) {
	p, h := newHarness(t, time.Second)
	h.telemetry.setFlushErr(errors.New("down"))
	ctx := context.Background()
	if p.ProcessBatch(ctx, []Record{record(0, 0, []byte(validRaw)), record(1, 0, []byte(validRaw))}) == nil {
		t.Fatal("expected failure")
	}
	p.Forget([]int32{0})
	h.telemetry.setFlushErr(nil)
	if err := p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if _, offs := h.committer.snapshot(); len(offs) != 1 || offs[1] != 1 {
		t.Fatal(offs)
	}
}

func TestIdleDriftRetry(t *testing.T) {
	p, h := newHarness(t, time.Second)
	ctx := context.Background()
	if err := p.ProcessBatch(ctx, []Record{record(0, 1, []byte(driftRaw))}); err != nil {
		t.Fatal(err)
	}
	h.clock.Advance(time.Minute)
	h.publisher.err = errors.New("unavailable")
	if p.ProcessBatch(ctx, nil) == nil {
		t.Fatal("expected publish failure")
	}
	h.publisher.err = nil
	if err := p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if len(h.publisher.snapshot()) != 1 {
		t.Fatal("lost summary")
	}
}

func TestMissingRecordTimeIsQuarantined(t *testing.T) {
	p, h := newHarness(t, time.Minute)
	rec := record(0, 0, []byte(validRaw))
	rec.Timestamp = time.Time{}
	if err := p.ProcessBatch(context.Background(), []Record{rec}); err != nil {
		t.Fatal(err)
	}
	if dlq := h.dlq.snapshot(); len(dlq) != 1 || dlq[0].ErrorCategory != "invalid_value" {
		t.Fatal(dlq)
	}
}

type gatedPublisher struct {
	*fakePublisher
	started chan struct{}
	release chan struct{}
}

func (p gatedPublisher) Flush(ctx context.Context) error {
	close(p.started)
	select {
	case <-p.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type signalingTelemetry struct {
	*fakeTelemetry
	flushed chan struct{}
}

func (s signalingTelemetry) Flush(ctx context.Context) error {
	err := s.fakeTelemetry.Flush(ctx)
	close(s.flushed)
	return err
}

func TestTelemetryFlushOverlapsDeliveryButCommitWaits(t *testing.T) {
	p, h := newHarness(t, time.Second)
	publisher := gatedPublisher{h.publisher, make(chan struct{}), make(chan struct{})}
	telemetry := signalingTelemetry{h.telemetry, make(chan struct{})}
	p.cfg.Publisher = publisher
	p.cfg.Sinks.Telemetry = telemetry
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- p.ProcessBatch(ctx, []Record{record(0, 0, []byte(validRaw)), record(0, 1, []byte(badRaw))})
	}()
	for _, signal := range []chan struct{}{publisher.started, telemetry.flushed} {
		select {
		case <-signal:
		case <-ctx.Done():
			t.Fatal("telemetry blocked on Kafka delivery")
		}
	}
	if calls, _ := h.committer.snapshot(); calls != 0 {
		t.Fatal("offset committed before Kafka acknowledged")
	}
	close(publisher.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if calls, offsets := h.committer.snapshot(); calls != 1 || offsets[0] != 2 {
		t.Fatal(calls, offsets)
	}
}
