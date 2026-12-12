// Command dashboard serves the live pipeline UI, REST endpoints, and SSE feed.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"skystream/internal/clickhouse"
	"skystream/internal/config"
	"skystream/internal/dashboard"
)

func main() {
	if err := run(); err != nil {
		slog.Error("dashboard failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.LoadFromEnv()
	if err != nil {
		return err
	}

	fs := flag.NewFlagSet("dashboard", flag.ExitOnError)
	brokers := fs.String("brokers", strings.Join(cfg.Kafka.Brokers, ","), "comma-separated broker addresses")
	group := fs.String("group", cfg.Kafka.ConsumerGroup, "consumer group to inspect")
	topic := fs.String("topic", cfg.Kafka.RawTopic, "topic to report lag for")
	httpAddr := fs.String("http", cfg.HTTP.Addr, "dashboard listener")
	healthcheck := fs.Bool("healthcheck", false, "probe the local /healthz endpoint and exit")
	if err := fs.Parse(os.Args[1:]); err != nil {
		return err
	}

	cfg.Kafka.Brokers = splitList(*brokers)
	cfg.Kafka.ConsumerGroup = *group
	cfg.Kafka.RawTopic = *topic
	cfg.HTTP.Addr = *httpAddr
	if err := cfg.Validate(); err != nil {
		return err
	}

	if *healthcheck {
		return probe(*httpAddr)
	}

	logger := newLogger(cfg.Log)
	slog.SetDefault(logger)

	conn, err := clickhouse.Open(clickhouse.Options{
		Addrs:        cfg.ClickHouse.Addrs,
		Database:     cfg.ClickHouse.Database,
		Username:     cfg.ClickHouse.Username,
		Password:     cfg.ClickHouse.Password,
		DialTimeout:  cfg.ClickHouse.DialTimeout,
		MaxOpenConns: 4,
	})
	if err != nil {
		return err
	}
	defer conn.Close()

	pingCtx, cancelPing := context.WithTimeout(context.Background(), 2*time.Second)
	if err := conn.Ping(pingCtx); err != nil {
		logger.Warn("clickhouse not ready yet; dashboard will retry", "error", err)
	}
	cancelPing()

	adminClient, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Kafka.Brokers...),
		kgo.ClientID(cfg.Kafka.ClientID+"-dashboard"),
	)
	if err != nil {
		return err
	}
	defer adminClient.Close()

	store := dashboard.NewStore(conn)
	lag := dashboard.NewKafkaLag(kadm.NewClient(adminClient), cfg.Kafka.ConsumerGroup, cfg.Kafka.RawTopic)
	source := dashboard.NewLiveSource(store, lag, logger)
	hub := dashboard.NewHub()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go hub.Run(ctx, time.Second, func(ctx context.Context) ([]byte, error) {
		return snapshot(ctx, source)
	}, logger)

	server := &http.Server{
		Addr:              cfg.HTTP.Addr,
		Handler:           dashboard.NewServer(source, hub, logger).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	serverErr := make(chan error, 1)
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	logger.Info("dashboard started",
		"addr", cfg.HTTP.Addr,
		"group", cfg.Kafka.ConsumerGroup,
		"topic", cfg.Kafka.RawTopic,
	)

	select {
	case <-ctx.Done():
	case err := <-serverErr:
		return fmt.Errorf("dashboard: http server: %w", err)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("dashboard: shutdown: %w", err)
	}
	logger.Info("dashboard stopped")
	return nil
}

func snapshot(ctx context.Context, source *dashboard.LiveSource) ([]byte, error) {
	summary, err := source.Summary(ctx)
	if err != nil {
		return nil, err
	}
	latency, err := source.Latency(ctx, 15*time.Minute)
	if err != nil {
		return nil, err
	}
	drift, err := source.Drift(ctx, 50)
	if err != nil {
		return nil, err
	}
	dlq, err := source.DLQ(ctx, 25)
	if err != nil {
		return nil, err
	}
	flights, err := source.FlightStats(ctx)
	if err != nil {
		return nil, err
	}
	return json.Marshal(dashboard.StreamPayload{
		Summary: summary,
		Latency: latency,
		Drift:   drift,
		DLQ:     dlq,
		Flights: flights,
		SentAt:  time.Now(),
	})
}

func probe(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("dashboard: healthcheck address %q: %w", addr, err)
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	url := "http://" + net.JoinHostPort(host, port) + "/healthz"
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("dashboard: healthcheck status %d", resp.StatusCode)
	}
	return nil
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
