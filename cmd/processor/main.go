// Command processor consumes telemetry.raw, detects schema drift, routes
// poison pills to the DLQ, and micro-batches valid events into ClickHouse
// before committing Kafka offsets.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"skystream/internal/clickhouse"
	"skystream/internal/config"
	"skystream/internal/kafka"
	"skystream/internal/metrics"
	"skystream/internal/model"
	"skystream/internal/processor"
	"skystream/internal/schema"
)

func main() {
	if err := run(); err != nil {
		slog.Error("processor failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.LoadFromEnv()
	if err != nil {
		return err
	}

	fs := flag.NewFlagSet("processor", flag.ExitOnError)
	brokers := fs.String("brokers", strings.Join(cfg.Kafka.Brokers, ","), "comma-separated broker addresses")
	rawTopic := fs.String("topic", cfg.Kafka.RawTopic, "raw telemetry topic")
	group := fs.String("group", cfg.Kafka.ConsumerGroup, "consumer group")
	httpAddr := fs.String("http", cfg.HTTP.Addr, "metrics and health listener")
	strict := fs.Bool("strict", true, "reject unknown alt_baro strings")
	dedupWindow := fs.Duration("dedup-window", schema.DefaultDedupWindow, "schema drift aggregation window")
	maxRows := fs.Int("max-rows", cfg.ClickHouse.BatchSize, "rows per ClickHouse batch")
	flushInterval := fs.Duration("flush-interval", cfg.ClickHouse.FlushInterval, "maximum batch age")
	if err := fs.Parse(os.Args[1:]); err != nil {
		return err
	}

	cfg.Kafka.Brokers = splitList(*brokers)
	cfg.Kafka.RawTopic = *rawTopic
	cfg.Kafka.ConsumerGroup = *group
	cfg.HTTP.Addr = *httpAddr
	cfg.ClickHouse.BatchSize = *maxRows
	cfg.ClickHouse.FlushInterval = *flushInterval
	if err := cfg.Validate(); err != nil {
		return err
	}
	if *dedupWindow <= 0 {
		return errors.New("processor: dedup-window must be positive")
	}

	logger := newLogger(cfg.Log)
	slog.SetDefault(logger)
	m := metrics.New()

	conn, err := clickhouse.Open(clickhouse.Options{
		Addrs:        cfg.ClickHouse.Addrs,
		Database:     cfg.ClickHouse.Database,
		Username:     cfg.ClickHouse.Username,
		Password:     cfg.ClickHouse.Password,
		DialTimeout:  cfg.ClickHouse.DialTimeout,
		MaxOpenConns: 8,
	})
	if err != nil {
		return err
	}
	defer conn.Close()

	pingCtx, cancelPing := context.WithTimeout(context.Background(), 10*time.Second)
	err = conn.Ping(pingCtx)
	cancelPing()
	if err != nil {
		return fmt.Errorf("processor: clickhouse ping: %w", err)
	}

	batchConn := clickhouse.WrapConn(conn)
	onFlush := func(rows int, d time.Duration, err error) {
		m.ObserveFlush(rows, d, err)
		if err != nil {
			logger.Error("clickhouse flush failed", "rows", rows, "error", err)
		}
	}

	telemetryWriter, err := clickhouse.NewTelemetryWriter(batchConn, clickhouse.WriterConfig[model.TelemetryEvent]{
		MaxRetries:    3,
		MaxRows:       cfg.ClickHouse.BatchSize,
		FlushInterval: cfg.ClickHouse.FlushInterval,
		Prepare: func(event *model.TelemetryEvent) {
			now := time.Now()
			event.PersistedAtNS = now.UnixNano()
			if event.IngestedAtNS > 0 && event.PersistedAtNS >= event.IngestedAtNS {
				event.E2ELatencyMS = float64(event.PersistedAtNS-event.IngestedAtNS) / float64(time.Millisecond)
			}
		},
		OnFlush: onFlush,
		OnRows:  func(rows []model.TelemetryEvent) { recordAcknowledgement(m, rows, time.Now()) },
	})
	if err != nil {
		return err
	}
	driftWriter, err := clickhouse.NewSchemaDriftWriter(batchConn, clickhouse.WriterConfig[model.SchemaDriftEvent]{
		MaxRetries:    3,
		MaxRows:       cfg.ClickHouse.BatchSize,
		FlushInterval: cfg.ClickHouse.FlushInterval,
		OnFlush:       onFlush,
	})
	if err != nil {
		return err
	}
	dlqWriter, err := clickhouse.NewDLQWriter(batchConn, clickhouse.WriterConfig[model.DLQEvent]{
		MaxRetries:    3,
		MaxRows:       cfg.ClickHouse.BatchSize,
		FlushInterval: cfg.ClickHouse.FlushInterval,
		OnFlush:       onFlush,
	})
	if err != nil {
		return err
	}

	producer, err := kafka.NewProducer(cfg.Kafka.SchemaDriftTopic, kafka.Options{
		Brokers:               cfg.Kafka.Brokers,
		ClientID:              cfg.Kafka.ClientID + "-processor",
		Compression:           cfg.Kafka.Compression,
		ProducerBatchMaxBytes: cfg.Kafka.ProducerBatchMaxBytes,
		ProducerLinger:        cfg.Kafka.ProducerLinger,
		MaxBufferedRecords:    cfg.Kafka.MaxBufferedRecords,
	})
	if err != nil {
		return err
	}

	contract, err := schema.DefaultContract()
	if err != nil {
		return err
	}
	detector, err := schema.NewDetector(contract, schema.DetectorOptions{})
	if err != nil {
		return err
	}

	var proc *processor.Processor
	// The HTTP listener can start before the consumer has joined the group.
	// Track cooperative assignment deltas before advertising readiness.
	var assigned atomic.Bool
	owned := make(map[int32]bool)
	forget := func(parts map[string][]int32) {
		for _, partition := range parts[cfg.Kafka.RawTopic] {
			delete(owned, partition)
		}
		assigned.Store(len(owned) > 0)
		proc.Forget(parts[cfg.Kafka.RawTopic])
	}
	consumerOpts, err := kafka.ConsumerOptions(kafka.Options{
		Brokers:        cfg.Kafka.Brokers,
		ClientID:       cfg.Kafka.ClientID + "-processor",
		RawTopic:       cfg.Kafka.RawTopic,
		ConsumerGroup:  cfg.Kafka.ConsumerGroup,
		FetchMaxBytes:  cfg.Kafka.FetchMaxBytes,
		SessionTimeout: cfg.Kafka.SessionTimeout,
	})
	if err != nil {
		return err
	}
	consumerOpts = append(consumerOpts,
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, parts map[string][]int32) {
			for _, partition := range parts[cfg.Kafka.RawTopic] {
				owned[partition] = true
			}
			assigned.Store(len(owned) > 0)
		}),
		kgo.OnPartitionsRevoked(func(ctx context.Context, _ *kgo.Client, parts map[string][]int32) {
			if err := proc.OnRevoked(ctx); err != nil {
				logger.Error("revoke drain failed", "error", err)
			}
			forget(parts)
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, parts map[string][]int32) {
			forget(parts)
		}),
	)
	client, err := kgo.NewClient(consumerOpts...)
	if err != nil {
		return err
	}
	adapter := &consumerAdapter{client: client, topic: cfg.Kafka.RawTopic}

	proc, err = processor.New(processor.Config{
		ConsumerGroup: cfg.Kafka.ConsumerGroup,
		DriftTopic:    cfg.Kafka.SchemaDriftTopic,
		DLQTopic:      cfg.Kafka.DLQTopic,
		Detector:      detector,
		Normalizer:    schema.NewNormalizer(contract, *strict),
		Deduplicator:  schema.NewDeduplicator(*dedupWindow),
		Sinks: processor.Sinks{
			Telemetry: telemetryWriter,
			Drift:     driftWriter,
			DLQ:       dlqWriter,
		},
		Publisher: producer,
		Committer: adapter,
		Metrics:   m,
		Logger:    logger,
	})
	if err != nil {
		return err
	}

	var ready atomic.Bool
	mux := http.NewServeMux()
	mux.Handle("/metrics", m.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() || !assigned.Load() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain")
		io.WriteString(w, "ready\n")
	})
	server := &http.Server{
		Addr:              cfg.HTTP.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	serverErr := make(chan error, 1)
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ready.Store(true)
	logger.Info("processor started",
		"topic", cfg.Kafka.RawTopic,
		"group", cfg.Kafka.ConsumerGroup,
		"batch_rows", cfg.ClickHouse.BatchSize,
		"flush_interval", cfg.ClickHouse.FlushInterval.String(),
	)

	runErr := make(chan error, 1)
	go func() { runErr <- proc.Run(ctx, adapter) }()

	var runFailure error
	select {
	case <-ctx.Done():
		runFailure = <-runErr
	case runFailure = <-runErr:
	case serveErr := <-serverErr:
		stop()
		<-runErr
		runFailure = fmt.Errorf("http server: %w", serveErr)
	}

	ready.Store(false)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var errs []error
	if err := proc.Shutdown(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("processor shutdown: %w", err))
	}
	client.CloseAllowingRebalance()
	if err := telemetryWriter.Close(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("telemetry writer: %w", err))
	}
	if err := driftWriter.Close(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("drift writer: %w", err))
	}
	if err := dlqWriter.Close(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("dlq writer: %w", err))
	}
	if err := producer.Shutdown(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("producer: %w", err))
	}
	if err := server.Shutdown(shutdownCtx); err != nil {
		errs = append(errs, fmt.Errorf("http shutdown: %w", err))
	}
	if runFailure != nil && !errors.Is(runFailure, context.Canceled) {
		errs = append(errs, runFailure)
	}

	logger.Info("processor stopped")
	return errors.Join(errs...)
}

func recordAcknowledgement(m *metrics.Metrics, rows []model.TelemetryEvent, ack time.Time) {
	for _, event := range rows {
		if event.IngestedAtNS > 0 && ack.UnixNano() >= event.IngestedAtNS {
			event.MarkPersisted(ack)
			m.ObserveE2E(event.E2ELatencyMS)
		}
	}
	m.AddPersisted(len(rows))
}

type consumerAdapter struct {
	client *kgo.Client
	topic  string
}

func (c *consumerAdapter) Poll(ctx context.Context) ([]processor.Record, error) {
	c.client.AllowRebalance()
	// A poll deadline can expire after records are returned. Only fetch errors
	// signal an idle poll. Discarding returned records could skip their offsets.
	fetches := c.client.PollRecords(ctx, 5000)
	if errs := fetches.Errors(); len(errs) > 0 {
		return nil, errs[0].Err
	}
	raw := fetches.Records()
	records := make([]processor.Record, 0, len(raw))
	for _, rec := range raw {
		if rec.Topic != c.topic {
			return nil, fmt.Errorf("unexpected topic %q", rec.Topic)
		}
		records = append(records, processor.Record{
			Timestamp: rec.Timestamp,
			Topic:     rec.Topic,
			Partition: rec.Partition,
			Offset:    rec.Offset,
			Key:       rec.Key,
			Value:     rec.Value,
		})
	}
	return records, nil
}

func (c *consumerAdapter) Commit(ctx context.Context, offsets map[int32]int64) error {
	if len(offsets) == 0 {
		return nil
	}
	records := make([]*kgo.Record, 0, len(offsets))
	for partition, offset := range offsets {
		records = append(records, &kgo.Record{
			Topic:       c.topic,
			Partition:   partition,
			Offset:      offset - 1,
			LeaderEpoch: -1,
		})
	}
	return c.client.CommitRecords(ctx, records...)
}

func newLogger(cfg config.LogConfig) *slog.Logger {
	opts := &slog.HandlerOptions{Level: cfg.Level}
	if cfg.Format == "text" {
		return slog.New(slog.NewTextHandler(os.Stderr, opts))
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, opts))
}

func splitList(v string) []string {
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
