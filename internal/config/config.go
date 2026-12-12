// Package config loads the service configuration from the environment and
// validates it before any network resources are opened.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// EnvPrefix is prepended to every configuration key read from the environment.
const EnvPrefix = "SKYSTREAM_"

var identifierRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Config is the fully resolved configuration for the skystream binaries.
type Config struct {
	Kafka      KafkaConfig
	ClickHouse ClickHouseConfig
	HTTP       HTTPConfig
	Log        LogConfig
}

// KafkaConfig covers producer and consumer settings shared by the ingestor and
// processor.
type KafkaConfig struct {
	Brokers          []string
	ClientID         string
	ConsumerGroup    string
	RawTopic         string
	SchemaDriftTopic string
	DLQTopic         string
	FetchMaxBytes    int32
	SessionTimeout   time.Duration
}

// ClickHouseConfig covers the native-protocol connection and micro-batching.
type ClickHouseConfig struct {
	Addrs         []string
	Database      string
	Username      string
	Password      string
	BatchSize     int
	FlushInterval time.Duration
	DialTimeout   time.Duration
	SchemaPath    string
}

// HTTPConfig covers the metrics and dashboard listener.
type HTTPConfig struct {
	Addr string
}

// LogConfig controls structured logging output.
type LogConfig struct {
	Level  slog.Level
	Format string
}

// Default returns the configuration used for local development.
func Default() Config {
	return Config{
		Kafka: KafkaConfig{
			Brokers:          []string{"localhost:19092"},
			ClientID:         "skystream",
			ConsumerGroup:    "skystream-processor",
			RawTopic:         "telemetry.raw",
			SchemaDriftTopic: "telemetry.schema_drift",
			DLQTopic:         "telemetry.dlq",
			FetchMaxBytes:    16 << 20,
			SessionTimeout:   30 * time.Second,
		},
		ClickHouse: ClickHouseConfig{
			Addrs:         []string{"localhost:9000"},
			Database:      "skystream",
			Username:      "default",
			Password:      "",
			BatchSize:     2000,
			FlushInterval: 500 * time.Millisecond,
			DialTimeout:   5 * time.Second,
			SchemaPath:    "deploy/clickhouse/init.sql",
		},
		HTTP: HTTPConfig{Addr: ":8080"},
		Log:  LogConfig{Level: slog.LevelInfo, Format: "json"},
	}
}

// LoadFromEnv resolves the configuration from the process environment.
func LoadFromEnv() (Config, error) {
	return Load(os.LookupEnv)
}

// Load applies environment overrides on top of Default and validates the
// result. lookup is injected so callers can test without touching the process
// environment.
func Load(lookup func(string) (string, bool)) (Config, error) {
	cfg := Default()
	l := loader{lookup: lookup}

	l.list("KAFKA_BROKERS", &cfg.Kafka.Brokers)
	l.str("KAFKA_CLIENT_ID", &cfg.Kafka.ClientID)
	l.str("KAFKA_CONSUMER_GROUP", &cfg.Kafka.ConsumerGroup)
	l.str("KAFKA_RAW_TOPIC", &cfg.Kafka.RawTopic)
	l.str("KAFKA_SCHEMA_DRIFT_TOPIC", &cfg.Kafka.SchemaDriftTopic)
	l.str("KAFKA_DLQ_TOPIC", &cfg.Kafka.DLQTopic)
	l.int32("KAFKA_FETCH_MAX_BYTES", &cfg.Kafka.FetchMaxBytes)
	l.dur("KAFKA_SESSION_TIMEOUT", &cfg.Kafka.SessionTimeout)

	l.list("CLICKHOUSE_ADDRS", &cfg.ClickHouse.Addrs)
	l.str("CLICKHOUSE_DATABASE", &cfg.ClickHouse.Database)
	l.str("CLICKHOUSE_USERNAME", &cfg.ClickHouse.Username)
	l.str("CLICKHOUSE_PASSWORD", &cfg.ClickHouse.Password)
	l.int("CLICKHOUSE_BATCH_SIZE", &cfg.ClickHouse.BatchSize)
	l.dur("CLICKHOUSE_FLUSH_INTERVAL", &cfg.ClickHouse.FlushInterval)
	l.dur("CLICKHOUSE_DIAL_TIMEOUT", &cfg.ClickHouse.DialTimeout)
	l.str("CLICKHOUSE_SCHEMA_PATH", &cfg.ClickHouse.SchemaPath)

	l.str("HTTP_ADDR", &cfg.HTTP.Addr)
	l.level("LOG_LEVEL", &cfg.Log.Level)
	l.str("LOG_FORMAT", &cfg.Log.Format)

	if err := l.err(); err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate reports every configuration problem it finds instead of stopping at
// the first one.
func (c Config) Validate() error {
	var errs []error

	if len(c.Kafka.Brokers) == 0 {
		errs = append(errs, errors.New("kafka.brokers: at least one broker is required"))
	}
	for _, b := range c.Kafka.Brokers {
		if err := validateHostPort(b); err != nil {
			errs = append(errs, fmt.Errorf("kafka.brokers: %q: %w", b, err))
		}
	}
	if strings.TrimSpace(c.Kafka.ClientID) == "" {
		errs = append(errs, errors.New("kafka.client_id: must not be empty"))
	}
	if strings.TrimSpace(c.Kafka.ConsumerGroup) == "" {
		errs = append(errs, errors.New("kafka.consumer_group: must not be empty"))
	}
	topics := map[string]string{
		"kafka.raw_topic":          c.Kafka.RawTopic,
		"kafka.schema_drift_topic": c.Kafka.SchemaDriftTopic,
		"kafka.dlq_topic":          c.Kafka.DLQTopic,
	}
	seen := make(map[string]string, len(topics))
	for name, topic := range topics {
		if strings.TrimSpace(topic) == "" {
			errs = append(errs, fmt.Errorf("%s: must not be empty", name))
			continue
		}
		if prev, dup := seen[topic]; dup {
			errs = append(errs, fmt.Errorf("%s: duplicates %s (%q)", name, prev, topic))
		}
		seen[topic] = name
	}
	if c.Kafka.FetchMaxBytes <= 0 {
		errs = append(errs, errors.New("kafka.fetch_max_bytes: must be positive"))
	}
	if c.Kafka.SessionTimeout <= 0 {
		errs = append(errs, errors.New("kafka.session_timeout: must be positive"))
	}

	if len(c.ClickHouse.Addrs) == 0 {
		errs = append(errs, errors.New("clickhouse.addrs: at least one address is required"))
	}
	for _, a := range c.ClickHouse.Addrs {
		if err := validateHostPort(a); err != nil {
			errs = append(errs, fmt.Errorf("clickhouse.addrs: %q: %w", a, err))
		}
	}
	if !identifierRE.MatchString(c.ClickHouse.Database) {
		errs = append(errs, fmt.Errorf("clickhouse.database: %q is not a valid identifier", c.ClickHouse.Database))
	}
	if strings.TrimSpace(c.ClickHouse.Username) == "" {
		errs = append(errs, errors.New("clickhouse.username: must not be empty"))
	}
	if c.ClickHouse.BatchSize <= 0 {
		errs = append(errs, errors.New("clickhouse.batch_size: must be positive"))
	}
	if c.ClickHouse.FlushInterval <= 0 {
		errs = append(errs, errors.New("clickhouse.flush_interval: must be positive"))
	}
	if c.ClickHouse.DialTimeout <= 0 {
		errs = append(errs, errors.New("clickhouse.dial_timeout: must be positive"))
	}
	if strings.TrimSpace(c.ClickHouse.SchemaPath) == "" {
		errs = append(errs, errors.New("clickhouse.schema_path: must not be empty"))
	}

	if err := validateListenAddr(c.HTTP.Addr); err != nil {
		errs = append(errs, fmt.Errorf("http.addr: %w", err))
	}

	switch c.Log.Format {
	case "json", "text":
	default:
		errs = append(errs, fmt.Errorf("log.format: %q is not one of json, text", c.Log.Format))
	}

	return errors.Join(errs...)
}

// loader accumulates parse errors so a single Load call can report all bad
// environment variables at once.
type loader struct {
	lookup func(string) (string, bool)
	errs   []error
}

func (l *loader) err() error { return errors.Join(l.errs...) }

func (l *loader) raw(key string) (string, bool) {
	v, ok := l.lookup(EnvPrefix + key)
	if !ok {
		return "", false
	}
	return strings.TrimSpace(v), true
}

func (l *loader) str(key string, dst *string) {
	if v, ok := l.raw(key); ok {
		*dst = v
	}
}

func (l *loader) list(key string, dst *[]string) {
	if v, ok := l.raw(key); ok {
		parts := strings.Split(v, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, p)
			}
		}
		*dst = out
	}
}

func (l *loader) int(key string, dst *int) {
	if v, ok := l.raw(key); ok {
		n, err := strconv.Atoi(v)
		if err != nil {
			l.errs = append(l.errs, fmt.Errorf("%s%s: %q is not an integer", EnvPrefix, key, v))
			return
		}
		*dst = n
	}
}

func (l *loader) int32(key string, dst *int32) {
	if v, ok := l.raw(key); ok {
		n, err := strconv.ParseInt(v, 10, 32)
		if err != nil {
			l.errs = append(l.errs, fmt.Errorf("%s%s: %q is not a 32-bit integer", EnvPrefix, key, v))
			return
		}
		*dst = int32(n)
	}
}

func (l *loader) dur(key string, dst *time.Duration) {
	if v, ok := l.raw(key); ok {
		d, err := time.ParseDuration(v)
		if err != nil {
			l.errs = append(l.errs, fmt.Errorf("%s%s: %q is not a duration", EnvPrefix, key, v))
			return
		}
		*dst = d
	}
}

func (l *loader) level(key string, dst *slog.Level) {
	if v, ok := l.raw(key); ok {
		lv, err := parseLevel(v)
		if err != nil {
			l.errs = append(l.errs, fmt.Errorf("%s%s: %w", EnvPrefix, key, err))
			return
		}
		*dst = lv
	}
}

func parseLevel(v string) (slog.Level, error) {
	switch strings.ToLower(v) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("%q is not one of debug, info, warn, error", v)
	}
}

func validateHostPort(addr string) error {
	if addr == "" {
		return errors.New("address is empty")
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return errors.New("expected host:port")
	}
	if strings.TrimSpace(host) == "" {
		return errors.New("host is empty")
	}
	return validatePort(port)
}

func validateListenAddr(addr string) error {
	if addr == "" {
		return errors.New("address is empty")
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return errors.New("expected [host]:port")
	}
	return validatePort(port)
}

func validatePort(port string) error {
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("port %q is out of range", port)
	}
	return nil
}
