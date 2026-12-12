package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func lookupFrom(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load(lookupFrom(nil))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got, want := cfg.Kafka.Brokers, []string{"localhost:19092"}; len(got) != 1 || got[0] != want[0] {
		t.Errorf("brokers = %v, want %v", got, want)
	}
	if cfg.ClickHouse.BatchSize != 2000 {
		t.Errorf("batch size = %d, want 2000", cfg.ClickHouse.BatchSize)
	}
	if cfg.ClickHouse.FlushInterval != 500*time.Millisecond {
		t.Errorf("flush interval = %v, want 500ms", cfg.ClickHouse.FlushInterval)
	}
	if cfg.Log.Level != slog.LevelInfo || cfg.Log.Format != "json" {
		t.Errorf("log = %v/%s, want info/json", cfg.Log.Level, cfg.Log.Format)
	}
	if cfg.HTTP.Addr != ":8080" {
		t.Errorf("http addr = %q, want :8080", cfg.HTTP.Addr)
	}
}

func TestLoadOverrides(t *testing.T) {
	cfg, err := Load(lookupFrom(map[string]string{
		"SKYSTREAM_KAFKA_BROKERS":             "broker-a:9092, broker-b:9092",
		"SKYSTREAM_KAFKA_CONSUMER_GROUP":      "group-x",
		"SKYSTREAM_CLICKHOUSE_ADDRS":          "ch-a:9000",
		"SKYSTREAM_CLICKHOUSE_BATCH_SIZE":     "500",
		"SKYSTREAM_CLICKHOUSE_FLUSH_INTERVAL": "250ms",
		"SKYSTREAM_HTTP_ADDR":                 "127.0.0.1:9090",
		"SKYSTREAM_LOG_LEVEL":                 "debug",
		"SKYSTREAM_LOG_FORMAT":                "text",
		"SKYSTREAM_KAFKA_FETCH_MAX_BYTES":     "1048576",
		"SKYSTREAM_CLICKHOUSE_SCHEMA_PATH":    "/tmp/schema.sql",
		"SKYSTREAM_KAFKA_SESSION_TIMEOUT":     "45s",
		"SKYSTREAM_CLICKHOUSE_DIAL_TIMEOUT":   "2s",
	}))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.Kafka.Brokers) != 2 || cfg.Kafka.Brokers[1] != "broker-b:9092" {
		t.Errorf("brokers = %v", cfg.Kafka.Brokers)
	}
	if cfg.Kafka.FetchMaxBytes != 1<<20 {
		t.Errorf("fetch max bytes = %d", cfg.Kafka.FetchMaxBytes)
	}
	if cfg.Kafka.SessionTimeout != 45*time.Second {
		t.Errorf("session timeout = %v", cfg.Kafka.SessionTimeout)
	}
	if cfg.ClickHouse.BatchSize != 500 || cfg.ClickHouse.FlushInterval != 250*time.Millisecond {
		t.Errorf("clickhouse batching = %d/%v", cfg.ClickHouse.BatchSize, cfg.ClickHouse.FlushInterval)
	}
	if cfg.ClickHouse.DialTimeout != 2*time.Second {
		t.Errorf("dial timeout = %v", cfg.ClickHouse.DialTimeout)
	}
	if cfg.HTTP.Addr != "127.0.0.1:9090" {
		t.Errorf("http addr = %q", cfg.HTTP.Addr)
	}
	if cfg.Log.Level != slog.LevelDebug || cfg.Log.Format != "text" {
		t.Errorf("log = %v/%s", cfg.Log.Level, cfg.Log.Format)
	}
}

func TestLoadParseErrors(t *testing.T) {
	_, err := Load(lookupFrom(map[string]string{
		"SKYSTREAM_CLICKHOUSE_BATCH_SIZE":     "many",
		"SKYSTREAM_CLICKHOUSE_FLUSH_INTERVAL": "soon",
		"SKYSTREAM_KAFKA_FETCH_MAX_BYTES":     "9999999999999",
		"SKYSTREAM_LOG_LEVEL":                 "verbose",
	}))
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, want := range []string{"CLICKHOUSE_BATCH_SIZE", "CLICKHOUSE_FLUSH_INTERVAL", "KAFKA_FETCH_MAX_BYTES", "LOG_LEVEL"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
}

func TestValidateRejectsBadValues(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{"no brokers", func(c *Config) { c.Kafka.Brokers = nil }, "kafka.brokers"},
		{"bad broker", func(c *Config) { c.Kafka.Brokers = []string{"localhost"} }, "kafka.brokers"},
		{"empty group", func(c *Config) { c.Kafka.ConsumerGroup = " " }, "consumer_group"},
		{"duplicate topics", func(c *Config) { c.Kafka.DLQTopic = c.Kafka.RawTopic }, "duplicates"},
		{"zero fetch", func(c *Config) { c.Kafka.FetchMaxBytes = 0 }, "fetch_max_bytes"},
		{"bad database", func(c *Config) { c.ClickHouse.Database = "sky-stream" }, "clickhouse.database"},
		{"zero batch", func(c *Config) { c.ClickHouse.BatchSize = 0 }, "batch_size"},
		{"zero flush", func(c *Config) { c.ClickHouse.FlushInterval = 0 }, "flush_interval"},
		{"bad http", func(c *Config) { c.HTTP.Addr = "nonsense" }, "http.addr"},
		{"bad format", func(c *Config) { c.Log.Format = "xml" }, "log.format"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := Default()
			tt.mutate(&cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatal("expected validation error")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q does not mention %q", err, tt.want)
			}
		})
	}
}

func TestValidateReportsAllErrors(t *testing.T) {
	cfg := Default()
	cfg.Kafka.Brokers = nil
	cfg.ClickHouse.BatchSize = -1
	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
	if !strings.Contains(err.Error(), "kafka.brokers") || !strings.Contains(err.Error(), "batch_size") {
		t.Errorf("expected both errors, got %q", err)
	}
}
