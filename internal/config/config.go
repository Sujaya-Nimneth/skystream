// Package config loads the service configuration from the environment and
// validates it before any network resources are opened.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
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
	ADSB       ADSBConfig
	HTTP       HTTPConfig
	Log        LogConfig
}

// KafkaConfig covers producer and consumer settings shared by the ingestor and
// processor.
type KafkaConfig struct {
	Brokers               []string
	ClientID              string
	ConsumerGroup         string
	RawTopic              string
	SchemaDriftTopic      string
	DLQTopic              string
	FetchMaxBytes         int32
	SessionTimeout        time.Duration
	Compression           string
	ProducerBatchMaxBytes int32
	ProducerLinger        time.Duration
	MaxBufferedRecords    int
}

// ADSBConfig controls the live and synthetic aircraft feeds.
type ADSBConfig struct {
	BaseURL      string
	Mode         string
	PollInterval time.Duration
	HTTPTimeout  time.Duration
	Regions      []Region
}

// Region is one regional query around an airspace hub.
type Region struct {
	Name     string
	Lat      float64
	Lon      float64
	RadiusNM int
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
			Brokers:               []string{"localhost:19092"},
			ClientID:              "skystream",
			ConsumerGroup:         "skystream-processor",
			RawTopic:              "telemetry.raw",
			SchemaDriftTopic:      "telemetry.schema_drift",
			DLQTopic:              "telemetry.dlq",
			FetchMaxBytes:         16 << 20,
			SessionTimeout:        30 * time.Second,
			Compression:           "zstd",
			ProducerBatchMaxBytes: 1 << 20,
			ProducerLinger:        5 * time.Millisecond,
			MaxBufferedRecords:    10_000,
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
		ADSB: ADSBConfig{
			BaseURL:      "https://api.adsb.lol",
			Mode:         "auto",
			PollInterval: 10 * time.Second,
			HTTPTimeout:  15 * time.Second,
			Regions: []Region{
				{Name: "london", Lat: 51.5074, Lon: -0.1278, RadiusNM: 250},
				{Name: "new-york", Lat: 40.7128, Lon: -74.0060, RadiusNM: 250},
				{Name: "frankfurt", Lat: 50.1109, Lon: 8.6821, RadiusNM: 250},
			},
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
	l.str("KAFKA_COMPRESSION", &cfg.Kafka.Compression)
	l.int32("KAFKA_PRODUCER_BATCH_MAX_BYTES", &cfg.Kafka.ProducerBatchMaxBytes)
	l.dur("KAFKA_PRODUCER_LINGER", &cfg.Kafka.ProducerLinger)
	l.int("KAFKA_MAX_BUFFERED_RECORDS", &cfg.Kafka.MaxBufferedRecords)

	l.str("ADSB_BASE_URL", &cfg.ADSB.BaseURL)
	l.str("ADSB_MODE", &cfg.ADSB.Mode)
	l.dur("ADSB_POLL_INTERVAL", &cfg.ADSB.PollInterval)
	l.dur("ADSB_HTTP_TIMEOUT", &cfg.ADSB.HTTPTimeout)
	l.regions("ADSB_REGIONS", &cfg.ADSB.Regions)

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
	switch c.Kafka.Compression {
	case "none", "gzip", "snappy", "lz4", "zstd":
	default:
		errs = append(errs, fmt.Errorf("kafka.compression: %q is not one of none, gzip, snappy, lz4, zstd", c.Kafka.Compression))
	}
	if c.Kafka.ProducerBatchMaxBytes <= 0 {
		errs = append(errs, errors.New("kafka.producer_batch_max_bytes: must be positive"))
	}
	if c.Kafka.ProducerLinger < 0 {
		errs = append(errs, errors.New("kafka.producer_linger: must not be negative"))
	}
	if c.Kafka.MaxBufferedRecords <= 0 {
		errs = append(errs, errors.New("kafka.max_buffered_records: must be positive"))
	}

	if err := validateBaseURL(c.ADSB.BaseURL); err != nil {
		errs = append(errs, fmt.Errorf("adsb.base_url: %w", err))
	}
	switch c.ADSB.Mode {
	case "auto", "live", "synthetic":
	default:
		errs = append(errs, fmt.Errorf("adsb.mode: %q is not one of auto, live, synthetic", c.ADSB.Mode))
	}
	if c.ADSB.PollInterval <= 0 {
		errs = append(errs, errors.New("adsb.poll_interval: must be positive"))
	}
	if c.ADSB.HTTPTimeout <= 0 {
		errs = append(errs, errors.New("adsb.http_timeout: must be positive"))
	}
	if len(c.ADSB.Regions) == 0 {
		errs = append(errs, errors.New("adsb.regions: at least one region is required"))
	}
	for i, r := range c.ADSB.Regions {
		if err := validateRegion(r); err != nil {
			errs = append(errs, fmt.Errorf("adsb.regions[%d]: %w", i, err))
		}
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

func (l *loader) regions(key string, dst *[]Region) {
	v, ok := l.raw(key)
	if !ok {
		return
	}
	out := make([]Region, 0, 4)
	for _, spec := range strings.Split(v, ";") {
		spec = strings.TrimSpace(spec)
		if spec == "" {
			continue
		}
		name, coords, ok := strings.Cut(spec, ":")
		if !ok {
			l.errs = append(l.errs, fmt.Errorf("%s%s: %q must be name:lat,lon,radius", EnvPrefix, key, spec))
			continue
		}
		parts := strings.Split(coords, ",")
		if len(parts) != 3 {
			l.errs = append(l.errs, fmt.Errorf("%s%s: %q must be name:lat,lon,radius", EnvPrefix, key, spec))
			continue
		}
		lat, errLat := strconv.ParseFloat(strings.TrimSpace(parts[0]), 64)
		lon, errLon := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
		radius, errRadius := strconv.Atoi(strings.TrimSpace(parts[2]))
		if errLat != nil || errLon != nil || errRadius != nil {
			l.errs = append(l.errs, fmt.Errorf("%s%s: %q has a non-numeric coordinate or radius", EnvPrefix, key, spec))
			continue
		}
		out = append(out, Region{
			Name:     strings.TrimSpace(name),
			Lat:      lat,
			Lon:      lon,
			RadiusNM: radius,
		})
	}
	*dst = out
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

func validateBaseURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return errors.New("must use http or https")
	}
	if u.Host == "" {
		return errors.New("host is required")
	}
	return nil
}

func validateRegion(r Region) error {
	var errs []error
	if strings.TrimSpace(r.Name) == "" {
		errs = append(errs, errors.New("name must not be empty"))
	}
	if r.Lat < -90 || r.Lat > 90 {
		errs = append(errs, fmt.Errorf("lat %v is outside [-90, 90]", r.Lat))
	}
	if r.Lon < -180 || r.Lon > 180 {
		errs = append(errs, fmt.Errorf("lon %v is outside [-180, 180]", r.Lon))
	}
	if r.RadiusNM < 1 || r.RadiusNM > 1000 {
		errs = append(errs, fmt.Errorf("radius_nm %d is outside [1, 1000]", r.RadiusNM))
	}
	return errors.Join(errs...)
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
