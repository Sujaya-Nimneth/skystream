// Package processor implements the streaming pipeline: detect drift, route
// poison pills, normalize, buffer into ClickHouse, then commit Kafka offsets.
package processor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"skystream/internal/adsb"
	"skystream/internal/metrics"
	"skystream/internal/model"
	"skystream/internal/schema"
)

// Record is one consumed Kafka message.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
}

// Consumer polls records. Implementations must not auto-commit.
type Consumer interface {
	Poll(ctx context.Context) ([]Record, error)
}

// Committer commits next offsets per partition.
type Committer interface {
	Commit(ctx context.Context, offsets map[int32]int64) error
}

// Publisher writes drift and DLQ messages back to Kafka.
type Publisher interface {
	PublishTo(ctx context.Context, topic, key string, value []byte) error
}

// TelemetrySink buffers normalized events.
type TelemetrySink interface {
	Add(ctx context.Context, event model.TelemetryEvent) error
	Flush(ctx context.Context) error
}

// DriftSink buffers schema-drift summaries.
type DriftSink interface {
	Add(ctx context.Context, event model.SchemaDriftEvent) error
	Flush(ctx context.Context) error
}

// DLQSink buffers dead-letter records.
type DLQSink interface {
	Add(ctx context.Context, event model.DLQEvent) error
	Flush(ctx context.Context) error
}

// Sinks groups the three ClickHouse writers.
type Sinks struct {
	Telemetry TelemetrySink
	Drift     DriftSink
	DLQ       DLQSink
}

// Config wires the processor.
type Config struct {
	ConsumerGroup string
	DriftTopic    string
	DLQTopic      string

	Detector     *schema.Detector
	Normalizer   *schema.Normalizer
	Deduplicator *schema.Deduplicator

	Sinks     Sinks
	Publisher Publisher
	Committer Committer
	Metrics   *metrics.Metrics
	Logger    *slog.Logger
	Now       func() time.Time
}

// Processor owns offset bookkeeping and the per-batch commit barrier.
type Processor struct {
	cfg Config

	mu      sync.Mutex
	pending map[int32]int64
}

// New validates dependencies and builds a processor.
func New(cfg Config) (*Processor, error) {
	switch {
	case cfg.Detector == nil:
		return nil, errors.New("processor: detector is required")
	case cfg.Normalizer == nil:
		return nil, errors.New("processor: normalizer is required")
	case cfg.Deduplicator == nil:
		return nil, errors.New("processor: deduplicator is required")
	case cfg.Sinks.Telemetry == nil || cfg.Sinks.Drift == nil || cfg.Sinks.DLQ == nil:
		return nil, errors.New("processor: all three sinks are required")
	case cfg.Publisher == nil:
		return nil, errors.New("processor: publisher is required")
	case cfg.Committer == nil:
		return nil, errors.New("processor: committer is required")
	case cfg.DriftTopic == "" || cfg.DLQTopic == "":
		return nil, errors.New("processor: drift and DLQ topics are required")
	}
	if cfg.Metrics == nil {
		cfg.Metrics = metrics.New()
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Processor{cfg: cfg, pending: make(map[int32]int64)}, nil
}

// Run polls and processes batches until the context is canceled or a batch
// fails. Offsets are only committed after the ClickHouse writers acknowledge.
func (p *Processor) Run(ctx context.Context, consumer Consumer) error {
	for {
		records, err := consumer.Poll(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("processor: poll: %w", err)
		}
		if len(records) == 0 {
			continue
		}
		if err := p.ProcessBatch(ctx, records); err != nil {
			return err
		}
	}
}

// ProcessBatch classifies every record, flushes all sinks, then commits the
// batch's offsets. A sink failure leaves offsets uncommitted.
func (p *Processor) ProcessBatch(ctx context.Context, records []Record) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, rec := range records {
		if err := p.processRecord(ctx, rec); err != nil {
			return fmt.Errorf("processor: partition %d offset %d: %w", rec.Partition, rec.Offset, err)
		}
		p.track(rec)
	}

	for _, alert := range p.cfg.Deduplicator.Flush(p.cfg.Now(), false) {
		if err := p.emitDrift(ctx, alert); err != nil {
			return err
		}
	}
	if err := p.flushSinks(ctx); err != nil {
		return err
	}
	return p.commitPending(ctx)
}

// Shutdown flushes buffered rows and pending dedup alerts, then commits.
func (p *Processor) Shutdown(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.drain(ctx, true)
}

// OnRevoked runs from the franz-go rebalance callback. It must finish before
// the partitions are reassigned, so it flushes and commits under the same lock
// as the poll loop.
func (p *Processor) OnRevoked(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.drain(ctx, false)
}

func (p *Processor) drain(ctx context.Context, forceDedup bool) error {
	for _, alert := range p.cfg.Deduplicator.Flush(p.cfg.Now(), forceDedup) {
		if err := p.emitDrift(ctx, alert); err != nil {
			return err
		}
	}
	if err := p.flushSinks(ctx); err != nil {
		return err
	}
	return p.commitPending(ctx)
}

func (p *Processor) processRecord(ctx context.Context, rec Record) error {
	p.cfg.Metrics.IncIngested()

	input := p.unwrap(rec)

	drifts, err := p.cfg.Detector.Inspect(input.raw)
	if err != nil {
		return p.toDLQ(ctx, rec, errorCategory(err), err)
	}
	for _, drift := range drifts {
		p.cfg.Metrics.IncDrift()
		if alert, ok := p.cfg.Deduplicator.Observe(drift, p.cfg.Now()); ok {
			if err := p.emitDrift(ctx, alert); err != nil {
				return err
			}
		}
	}

	event, err := p.cfg.Normalizer.Normalize(input.raw, input.ingestedAt)
	if err != nil {
		return p.toDLQ(ctx, rec, errorCategory(err), err)
	}
	if input.eventID != "" {
		event.EventID = input.eventID
	}
	if input.ingestedAtNS > 0 {
		event.IngestedAtNS = input.ingestedAtNS
	}
	if input.eventTimeNS > 0 {
		event.EventTime = time.Unix(0, input.eventTimeNS)
	}
	if err := p.cfg.Sinks.Telemetry.Add(ctx, event); err != nil {
		return fmt.Errorf("telemetry sink: %w", err)
	}
	return nil
}

type ingested struct {
	raw          []byte
	ingestedAt   time.Time
	ingestedAtNS int64
	eventID      string
	eventTimeNS  int64
}

// unwrap reads the TelemetryEnvelope written by the ingestor. Bare aircraft
// payloads are accepted for local testing.
// maxEventTimeNS bounds event timestamps to the year 2100. Upstream feeds that
// report milliseconds as seconds overflow int64; those values are ignored.
const maxEventTimeNS = int64(4102444800) * int64(time.Second)

func (p *Processor) unwrap(rec Record) ingested {
	var env adsb.TelemetryEnvelope
	if err := json.Unmarshal(rec.Value, &env); err == nil && len(env.RawPayload) > 0 {
		now := p.cfg.Now()
		at := now
		ingestedNS := int64(0)
		if env.IngestedAtNS > 0 && env.IngestedAtNS <= now.Add(time.Hour).UnixNano() {
			at = time.Unix(0, env.IngestedAtNS)
			ingestedNS = env.IngestedAtNS
		}
		eventTimeNS := int64(0)
		if env.EventTimeNS > 0 && env.EventTimeNS <= maxEventTimeNS {
			eventTimeNS = env.EventTimeNS
		}
		return ingested{
			raw:          env.RawPayload,
			ingestedAt:   at,
			ingestedAtNS: ingestedNS,
			eventID:      env.EventID,
			eventTimeNS:  eventTimeNS,
		}
	}
	return ingested{raw: rec.Value, ingestedAt: p.cfg.Now()}
}

func (p *Processor) toDLQ(ctx context.Context, rec Record, category string, cause error) error {
	payload, size, truncated := model.TruncatePayload(rec.Value)
	event := model.DLQEvent{
		FailedAt:      p.cfg.Now(),
		Topic:         rec.Topic,
		Partition:     rec.Partition,
		Offset:        rec.Offset,
		ConsumerGroup: p.cfg.ConsumerGroup,
		ErrorCategory: category,
		ErrorMessage:  cause.Error(),
		RawPayload:    payload,
		PayloadBytes:  size,
		Truncated:     truncated,
	}
	if err := p.cfg.Sinks.DLQ.Add(ctx, event); err != nil {
		return fmt.Errorf("dlq sink: %w", err)
	}
	blob, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal dlq event: %w", err)
	}
	key := string(rec.Key)
	if key == "" {
		key = "dlq"
	}
	if err := p.cfg.Publisher.PublishTo(ctx, p.cfg.DLQTopic, key, blob); err != nil {
		return fmt.Errorf("publish dlq: %w", err)
	}
	p.cfg.Metrics.IncDLQ()
	return nil
}

func (p *Processor) emitDrift(ctx context.Context, alert schema.Alert) error {
	event := model.SchemaDriftEvent{
		DriftTime:       alert.LastSeen,
		FieldPath:       alert.FieldPath,
		Kind:            alert.Kind,
		ExpectedType:    alert.ExpectedType,
		ObservedType:    alert.ObservedType,
		SampleValue:     alert.SampleValue,
		OccurrenceCount: uint64(alert.Count),
	}
	if err := p.cfg.Sinks.Drift.Add(ctx, event); err != nil {
		return fmt.Errorf("drift sink: %w", err)
	}
	blob, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal drift event: %w", err)
	}
	key := alert.FieldPath
	if key == "" {
		key = "schema_drift"
	}
	if err := p.cfg.Publisher.PublishTo(ctx, p.cfg.DriftTopic, key, blob); err != nil {
		return fmt.Errorf("publish drift: %w", err)
	}
	return nil
}

func (p *Processor) flushSinks(ctx context.Context) error {
	var errs []error
	if err := p.cfg.Sinks.Telemetry.Flush(ctx); err != nil {
		errs = append(errs, fmt.Errorf("telemetry flush: %w", err))
	}
	if err := p.cfg.Sinks.Drift.Flush(ctx); err != nil {
		errs = append(errs, fmt.Errorf("drift flush: %w", err))
	}
	if err := p.cfg.Sinks.DLQ.Flush(ctx); err != nil {
		errs = append(errs, fmt.Errorf("dlq flush: %w", err))
	}
	return errors.Join(errs...)
}

func (p *Processor) track(rec Record) {
	next := rec.Offset + 1
	if next > p.pending[rec.Partition] {
		p.pending[rec.Partition] = next
	}
}

func (p *Processor) commitPending(ctx context.Context) error {
	if len(p.pending) == 0 {
		return nil
	}
	offsets := make(map[int32]int64, len(p.pending))
	for partition, offset := range p.pending {
		offsets[partition] = offset
	}
	if err := p.cfg.Committer.Commit(ctx, offsets); err != nil {
		return fmt.Errorf("commit offsets: %w", err)
	}
	for partition := range offsets {
		delete(p.pending, partition)
	}
	return nil
}

func errorCategory(err error) string {
	switch {
	case errors.Is(err, schema.ErrMalformedJSON):
		return "malformed_json"
	case errors.Is(err, schema.ErrMissingKey):
		return "missing_required"
	case errors.Is(err, schema.ErrOutOfBounds):
		return "out_of_bounds"
	case errors.Is(err, schema.ErrUnexpectedType):
		return "unexpected_type"
	case errors.Is(err, schema.ErrInvalidValue):
		return "invalid_value"
	default:
		return "unknown"
	}
}
