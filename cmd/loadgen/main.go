// Command loadgen publishes deterministic ADS-B traffic at a target rate with
// configurable schema-drift and corruption ratios.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"

	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"skystream/internal/adsb"
	"skystream/internal/config"
	"skystream/internal/kafka"
)

func main() {
	if err := run(); err != nil {
		slog.Error("loadgen failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.LoadFromEnv()
	if err != nil {
		return err
	}

	fs := flag.NewFlagSet("loadgen", flag.ExitOnError)
	rate := fs.Int("rate", 20000, "target events per second")
	duration := fs.Duration("duration", 30*time.Second, "run duration; 0 runs until interrupted")
	workers := fs.Int("workers", 4, "publishing workers")
	driftRate := fs.Float64("drift-rate", 0.01, "fraction of events with schema drift")
	corruptRate := fs.Float64("corrupt-rate", 0.005, "fraction of events with corrupt payloads")
	seed := fs.Int64("seed", 1, "generator seed")
	brokers := fs.String("brokers", strings.Join(cfg.Kafka.Brokers, ","), "comma-separated broker addresses")
	topic := fs.String("topic", cfg.Kafka.RawTopic, "raw telemetry topic")
	buffer := fs.Int("buffer", 50_000, "max buffered records per producer")
	if err := fs.Parse(os.Args[1:]); err != nil {
		return err
	}

	if *rate <= 0 {
		return errors.New("loadgen: rate must be positive")
	}
	if *workers <= 0 {
		return errors.New("loadgen: workers must be positive")
	}
	if *duration < 0 {
		return errors.New("loadgen: duration must not be negative")
	}
	if *driftRate < 0 || *driftRate > 1 {
		return errors.New("loadgen: drift-rate must be within [0, 1]")
	}
	if *corruptRate < 0 || *corruptRate > 1 {
		return errors.New("loadgen: corrupt-rate must be within [0, 1]")
	}
	if *driftRate+*corruptRate > 1 {
		return errors.New("loadgen: drift-rate + corrupt-rate must not exceed 1")
	}

	cfg.Kafka.Brokers = splitList(*brokers)
	cfg.Kafka.RawTopic = *topic
	cfg.Kafka.MaxBufferedRecords = *buffer
	if err := cfg.Validate(); err != nil {
		return err
	}

	logger := newLogger(cfg.Log)
	slog.SetDefault(logger)

	producer, err := kafka.NewProducer(cfg.Kafka.RawTopic, kafka.Options{
		Brokers:               cfg.Kafka.Brokers,
		ClientID:              cfg.Kafka.ClientID + "-loadgen",
		Compression:           cfg.Kafka.Compression,
		ProducerBatchMaxBytes: cfg.Kafka.ProducerBatchMaxBytes,
		ProducerLinger:        cfg.Kafka.ProducerLinger,
		MaxBufferedRecords:    cfg.Kafka.MaxBufferedRecords,
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	total := int64(-1)
	if *duration > 0 {
		total = int64(float64(*rate) * duration.Seconds())
	}
	counts := &counters{}
	start := time.Now()
	failures := make(chan error, *workers)

	logger.Info("loadgen started",
		"rate", *rate,
		"duration", duration.String(),
		"workers", *workers,
		"drift_rate", *driftRate,
		"corrupt_rate", *corruptRate,
		"seed", *seed,
		"topic", cfg.Kafka.RawTopic,
	)

	var wg sync.WaitGroup
	for w := 0; w < *workers; w++ {
		count := total
		if total >= 0 {
			base := total / int64(*workers)
			count = base
			if int64(w) < total%int64(*workers) {
				count++
			}
		}
		gen := newGenerator(*seed+int64(w), *driftRate, *corruptRate)
		wg.Add(1)
		go func(id int, gen *generator, count int64) {
			defer wg.Done()
			if err := runWorker(ctx, producer, gen, count, *rate, *workers, id, start, counts); err != nil && !errors.Is(err, context.Canceled) {
				failures <- fmt.Errorf("worker %d: %w", id, err)
				stop()
			}
		}(w, gen, count)
	}
	wg.Wait()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := producer.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("producer shutdown: %w", err)
	}

	close(failures)
	if err := <-failures; err != nil {
		return err
	}
	valid, drift, corrupt := counts.snapshot()
	if total >= 0 && valid+drift+corrupt != total {
		return errors.New("loadgen interrupted")
	}
	logger.Info("loadgen stopped",
		"valid", valid,
		"drift", drift,
		"corrupt", corrupt,
		"total", valid+drift+corrupt,
	)
	return nil
}

// workerBudget distributes whole events round-robin from one elapsed-time clock.
func workerBudget(elapsed time.Duration, rate, workers, id int) int64 {
	total := int64(elapsed/time.Second)*int64(rate) + int64(elapsed%time.Second)*int64(rate)/int64(time.Second)
	return (total + int64(workers-1-id)) / int64(workers)
}

func runWorker(ctx context.Context, pub adsb.Publisher, gen *generator, count int64, rate, workers, id int, start time.Time, counts *counters) error {
	const tickInterval = 10 * time.Millisecond
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()

	var emitted int64
	for {
		if count >= 0 && emitted >= count {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}

		target := workerBudget(time.Since(start), rate, workers, id)
		if count >= 0 && target > count {
			target = count
		}
		for emitted < target {
			now := time.Now()
			env, kind := gen.Next(now)
			blob, err := json.Marshal(env)
			if err != nil {
				return fmt.Errorf("marshal envelope: %w", err)
			}
			if err := pub.Publish(ctx, env.ICAO24, blob); err != nil {
				return fmt.Errorf("publish: %w", err)
			}
			counts.add(kind)
			emitted++
		}
	}
}

type counters struct {
	valid   atomic.Int64
	drift   atomic.Int64
	corrupt atomic.Int64
}

func (c *counters) add(kind eventKind) {
	switch kind {
	case kindDrift:
		c.drift.Add(1)
	case kindCorrupt:
		c.corrupt.Add(1)
	default:
		c.valid.Add(1)
	}
}

func (c *counters) snapshot() (int64, int64, int64) {
	return c.valid.Load(), c.drift.Load(), c.corrupt.Load()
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
