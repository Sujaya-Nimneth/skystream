package adsb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"skystream/internal/model"
)

const (
	// DefaultBaseURL is the public ADS-B v2 feed.
	DefaultBaseURL = "https://api.adsb.lol"
	// DefaultUserAgent identifies the poller to the feed operator.
	DefaultUserAgent = "skystream/0.2 (telemetry pipeline; local development)"
	// maxFeedBytes bounds a single response body.
	maxFeedBytes = 32 << 20
)

// DefaultRegions covers three busy airspace hubs.
var DefaultRegions = []Region{
	{Name: "london", Lat: 51.5074, Lon: -0.1278, RadiusNM: 250},
	{Name: "new-york", Lat: 40.7128, Lon: -74.0060, RadiusNM: 250},
	{Name: "frankfurt", Lat: 50.1109, Lon: 8.6821, RadiusNM: 250},
}

// Region is one point/radius query around an airspace hub.
type Region struct {
	Name     string
	Lat      float64
	Lon      float64
	RadiusNM int
}

// Config controls the live client. Zero values select local defaults.
type Config struct {
	BaseURL          string
	Regions          []Region
	PollInterval     time.Duration
	HTTPTimeout      time.Duration
	UserAgent        string
	MaxRetries       int
	RetryBase        time.Duration
	MaxBackoff       time.Duration
	BreakerThreshold int
	BreakerCooldown  time.Duration
	MinRequestGap    time.Duration
	Now              func() time.Time
	Logger           *slog.Logger
}

// Client polls ADS-B v2 endpoints with ETag revalidation, retry backoff, and a
// circuit breaker.
type Client struct {
	baseURL    string
	regions    []Region
	httpClient *http.Client
	cfg        Config
	breaker    *breaker
	logger     *slog.Logger

	mu       sync.Mutex
	etags    map[string]string
	lastCall time.Time
}

// New validates cfg and fills defaults.
func New(cfg Config) (*Client, error) {
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultBaseURL
	}
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("adsb: invalid base url %q", cfg.BaseURL)
	}
	if len(cfg.Regions) == 0 {
		cfg.Regions = DefaultRegions
	}
	for _, r := range cfg.Regions {
		if err := validateRegion(r); err != nil {
			return nil, fmt.Errorf("adsb: region %q: %w", r.Name, err)
		}
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 10 * time.Second
	}
	if cfg.HTTPTimeout <= 0 {
		cfg.HTTPTimeout = 15 * time.Second
	}
	if cfg.UserAgent == "" {
		cfg.UserAgent = DefaultUserAgent
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 3
	}
	if cfg.RetryBase <= 0 {
		cfg.RetryBase = 250 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 5 * time.Second
	}
	if cfg.BreakerThreshold <= 0 {
		cfg.BreakerThreshold = 5
	}
	if cfg.BreakerCooldown <= 0 {
		cfg.BreakerCooldown = 30 * time.Second
	}
	if cfg.MinRequestGap < 0 {
		cfg.MinRequestGap = 0
	} else if cfg.MinRequestGap == 0 {
		cfg.MinRequestGap = time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	return &Client{
		baseURL: strings.TrimRight(cfg.BaseURL, "/"),
		regions: cfg.Regions,
		httpClient: &http.Client{
			Timeout: cfg.HTTPTimeout,
		},
		cfg:     cfg,
		breaker: newBreaker(cfg.BreakerThreshold, cfg.BreakerCooldown, cfg.Now),
		logger:  cfg.Logger,
		etags:   make(map[string]string),
	}, nil
}

// Regions returns the configured regions.
func (c *Client) Regions() []Region { return c.regions }

// FetchRegion performs one regional query. The bool reports a 304 Not Modified
// response.
func (c *Client) FetchRegion(ctx context.Context, region Region) ([]TelemetryEnvelope, bool, error) {
	if err := c.breaker.Allow(); err != nil {
		return nil, false, err
	}
	if err := c.waitTurn(ctx); err != nil {
		return nil, false, err
	}

	endpoint := c.regionURL(region)
	etag := c.etag(region.Name)
	ingestedAt := c.cfg.Now()

	var lastErr error
	for attempt := 0; attempt <= c.cfg.MaxRetries; attempt++ {
		envs, notModified, retryAfter, err := c.fetchOnce(ctx, endpoint, etag, region, ingestedAt)
		if err == nil {
			c.breaker.Success()
			return envs, notModified, nil
		}
		lastErr = err

		var permanent *permanentError
		if errors.As(err, &permanent) || attempt == c.cfg.MaxRetries {
			break
		}
		delay := c.backoff(attempt)
		if retryAfter > delay {
			delay = retryAfter
		}
		if err := sleepCtx(ctx, delay); err != nil {
			return nil, false, err
		}
	}

	c.breaker.Failure()
	return nil, false, lastErr
}

// Run polls every region on each interval until ctx is canceled. It performs a
// first cycle immediately.
func (c *Client) Run(ctx context.Context, out chan<- TelemetryEnvelope) error {
	ticker := time.NewTicker(c.cfg.PollInterval)
	defer ticker.Stop()

	for {
		for _, region := range c.regions {
			envs, notModified, err := c.FetchRegion(ctx, region)
			switch {
			case err == nil && !notModified:
				if err := sendAll(ctx, out, envs); err != nil {
					return err
				}
			case err != nil:
				if ctx.Err() != nil {
					return ctx.Err()
				}
				c.logger.Warn("adsb poll failed", "region", region.Name, "error", err)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Probe checks that the first region is reachable. It is used by auto mode to
// decide whether to fall back to synthetic traffic.
func (c *Client) Probe(ctx context.Context) error {
	_, _, err := c.FetchRegion(ctx, c.regions[0])
	c.setETag(c.regions[0].Name, "")
	return err
}

func (c *Client) fetchOnce(ctx context.Context, endpoint, etag string, region Region, ingestedAt time.Time) ([]TelemetryEnvelope, bool, time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, false, 0, &permanentError{err}
	}
	req.Header.Set("User-Agent", c.cfg.UserAgent)
	req.Header.Set("Accept", "application/json")
	if etag != "" {
		req.Header.Set("If-None-Match", etag)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, false, 0, err
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode == http.StatusOK:
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxFeedBytes))
		if err != nil {
			return nil, false, 0, fmt.Errorf("read feed: %w", err)
		}
		envs, skipped, err := parseFeed(body, region, ingestedAt)
		if err != nil {
			return nil, false, 0, &permanentError{err}
		}
		c.setETag(region.Name, resp.Header.Get("ETag"))
		if skipped > 0 {
			c.logger.Debug("skipped malformed aircraft", "region", region.Name, "skipped", skipped)
		}
		return envs, false, 0, nil

	case resp.StatusCode == http.StatusNotModified:
		return nil, true, 0, nil

	case resp.StatusCode == http.StatusTooManyRequests:
		return nil, false, parseRetryAfter(resp.Header.Get("Retry-After"), c.cfg.Now()), fmt.Errorf("rate limited: status %d", resp.StatusCode)

	case resp.StatusCode >= 500:
		return nil, false, parseRetryAfter(resp.Header.Get("Retry-After"), c.cfg.Now()), fmt.Errorf("upstream status %d", resp.StatusCode)

	default:
		return nil, false, 0, &permanentError{fmt.Errorf("upstream status %d", resp.StatusCode)}
	}
}

func (c *Client) regionURL(r Region) string {
	return fmt.Sprintf("%s/v2/point/%s/%s/%d",
		c.baseURL,
		strconv.FormatFloat(r.Lat, 'f', -1, 64),
		strconv.FormatFloat(r.Lon, 'f', -1, 64),
		r.RadiusNM,
	)
}

func (c *Client) waitTurn(ctx context.Context) error {
	c.mu.Lock()
	wait := time.Duration(0)
	if !c.lastCall.IsZero() {
		if elapsed := c.cfg.Now().Sub(c.lastCall); elapsed < c.cfg.MinRequestGap {
			wait = c.cfg.MinRequestGap - elapsed
		}
	}
	c.lastCall = c.cfg.Now()
	c.mu.Unlock()
	return sleepCtx(ctx, wait)
}

func (c *Client) etag(region string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.etags[region]
}

func (c *Client) setETag(region, tag string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.etags[region] = tag
}

func (c *Client) backoff(attempt int) time.Duration {
	if attempt > 20 {
		attempt = 20
	}
	d := c.cfg.RetryBase << attempt
	if d > c.cfg.MaxBackoff {
		d = c.cfg.MaxBackoff
	}
	return d
}

type feed struct {
	AC  []json.RawMessage `json:"ac"`
	Now float64           `json:"now"`
	Msg string            `json:"msg"`
}

type aircraftMeta struct {
	Hex     string   `json:"hex"`
	SeenPos *float64 `json:"seen_pos"`
	Now     *float64 `json:"now"`
}

// parseFeed converts the ac array into envelopes. Entries with unusable
// metadata, such as non-ICAO addresses prefixed with "~", are skipped so one
// odd aircraft cannot discard a whole regional response.
func parseFeed(body []byte, region Region, ingestedAt time.Time) ([]TelemetryEnvelope, int, error) {
	var f feed
	if err := json.Unmarshal(body, &f); err != nil {
		return nil, 0, fmt.Errorf("decode feed: %w", err)
	}

	source := "adsb.lol:" + region.Name
	envs := make([]TelemetryEnvelope, 0, len(f.AC))
	skipped := 0
	for _, raw := range f.AC {
		var meta aircraftMeta
		if err := json.Unmarshal(raw, &meta); err != nil || !model.IsICAO24(meta.Hex) {
			skipped++
			continue
		}
		observed := f.Now
		if meta.Now != nil {
			observed = *meta.Now
		}
		eventTime := ParseObservedTime(observed)
		if eventTime.IsZero() {
			eventTime = ingestedAt
		}
		icao24 := strings.ToLower(meta.Hex)

		envs = append(envs, TelemetryEnvelope{
			EventID:      model.DeterministicEventID("", icao24, eventTime, raw),
			ICAO24:       icao24,
			Source:       source,
			IngestedAtNS: ingestedAt.UnixNano(),
			EventTimeNS:  eventTime.UnixNano(),
			RawPayload:   append([]byte(nil), raw...),
		})
	}
	return envs, skipped, nil
}

// ParseObservedTime accepts seconds or milliseconds since the epoch. The
// adsb.lol v2 feed reports milliseconds; other feeds use seconds.
func ParseObservedTime(value float64) time.Time {
	switch {
	case value <= 0 || value > 4102444800000 || (value > 4102444800 && value < 1e11):
		return time.Time{}
	case value >= 1e11:
		return time.UnixMilli(int64(value))
	default:
		return time.Unix(0, int64(value*float64(time.Second)))
	}
}

func parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if secs, err := strconv.Atoi(value); err == nil {
		if secs <= 0 {
			return 0
		}
		return time.Duration(secs) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil {
		if d := at.Sub(now); d > 0 {
			return d
		}
	}
	return 0
}

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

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

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func sendAll(ctx context.Context, out chan<- TelemetryEnvelope, envs []TelemetryEnvelope) error {
	for _, env := range envs {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case out <- env:
		}
	}
	return nil
}
