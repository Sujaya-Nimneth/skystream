// Command ingestor polls public ADS-B feeds and publishes keyed telemetry
// envelopes to the raw Kafka topic.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"skystream/internal/adsb"
	"skystream/internal/config"
	"skystream/internal/kafka"
)

func main() {
	if err := run(); err != nil {
		slog.Error("ingestor failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.LoadFromEnv()
	if err != nil {
		return err
	}

	fs := flag.NewFlagSet("ingestor", flag.ExitOnError)
	mode := fs.String("mode", cfg.ADSB.Mode, "feed mode: auto, live, synthetic")
	brokers := fs.String("brokers", strings.Join(cfg.Kafka.Brokers, ","), "comma-separated broker addresses")
	topic := fs.String("topic", cfg.Kafka.RawTopic, "raw telemetry topic")
	syntheticAircraft := fs.Int("synthetic-aircraft", 100, "aircraft count in synthetic mode")
	syntheticSeed := fs.Int64("synthetic-seed", 1, "synthetic generator seed")
	if err := fs.Parse(os.Args[1:]); err != nil {
		return err
	}

	cfg.ADSB.Mode = *mode
	cfg.Kafka.Brokers = splitList(*brokers)
	cfg.Kafka.RawTopic = *topic
	if err := cfg.Validate(); err != nil {
		return err
	}

	logger := newLogger(cfg.Log)
	slog.SetDefault(logger)

	producer, err := kafka.NewProducer(cfg.Kafka.RawTopic, kafka.Options{
		Brokers:               cfg.Kafka.Brokers,
		ClientID:              cfg.Kafka.ClientID,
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

	source, err := buildSource(ctx, cfg, logger, *syntheticAircraft, *syntheticSeed)
	if err != nil {
		return err
	}
	logger.Info("ingestor started",
		"mode", cfg.ADSB.Mode,
		"topic", cfg.Kafka.RawTopic,
		"brokers", cfg.Kafka.Brokers,
		"compression", cfg.Kafka.Compression,
	)

	out := make(chan adsb.TelemetryEnvelope, 4096)
	sourceErr := make(chan error, 1)
	go func() { sourceErr <- source.Run(ctx, out) }()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var queued, acknowledged int64
	var failure error
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-ticker.C:
			if queued == acknowledged {
				continue
			}
			flushCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := producer.Flush(flushCtx)
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					failure = err
				}
				break loop
			}
			acknowledged = queued
			logger.Info("ingest progress", "queued", queued, "acknowledged", acknowledged)
		case env := <-out:
			if _, err := adsb.PublishEnvelopes(ctx, producer, []adsb.TelemetryEnvelope{env}); err != nil {
				if ctx.Err() != nil {
					break loop
				}
				logger.Error("publish failed", "icao24", env.ICAO24, "error", err)
				continue
			}
			queued++
		case err := <-sourceErr:
			if err != nil && !errors.Is(err, context.Canceled) {
				failure = err
			}
			break loop
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := producer.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("producer shutdown: %w", err)
	}
	logger.Info("ingestor stopped", "queued", queued, "acknowledged", queued)
	return failure
}

func buildSource(ctx context.Context, cfg config.Config, logger *slog.Logger, aircraft int, seed int64) (adsb.Source, error) {
	regions := make([]adsb.Region, 0, len(cfg.ADSB.Regions))
	for _, r := range cfg.ADSB.Regions {
		regions = append(regions, adsb.Region{Name: r.Name, Lat: r.Lat, Lon: r.Lon, RadiusNM: r.RadiusNM})
	}

	newSynthetic := func() (adsb.Source, error) {
		return adsb.NewSynthetic(adsb.SyntheticConfig{
			Seed:     seed,
			Aircraft: aircraft,
			Regions:  regions,
			Logger:   logger,
		})
	}

	live, err := adsb.New(adsb.Config{
		BaseURL:      cfg.ADSB.BaseURL,
		Regions:      regions,
		PollInterval: cfg.ADSB.PollInterval,
		HTTPTimeout:  cfg.ADSB.HTTPTimeout,
		Logger:       logger,
	})
	if err != nil {
		return nil, err
	}

	switch cfg.ADSB.Mode {
	case "synthetic":
		return newSynthetic()
	case "live":
		return live, nil
	case "auto":
		probeCtx, cancel := context.WithTimeout(ctx, cfg.ADSB.HTTPTimeout+5*time.Second)
		defer cancel()
		if err := live.Probe(probeCtx); err != nil {
			logger.Warn("live feed unavailable; using synthetic traffic", "error", err)
			return newSynthetic()
		}
		return live, nil
	default:
		return nil, fmt.Errorf("ingestor: unknown mode %q", cfg.ADSB.Mode)
	}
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
