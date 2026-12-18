package adsb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"skystream/internal/model"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (f *fakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.t
}

func (f *fakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.t = f.t.Add(d)
}

func testClient(t *testing.T, baseURL string, mutate func(*Config)) *Client {
	t.Helper()
	cfg := Config{
		BaseURL:          baseURL,
		Regions:          []Region{{Name: "test", Lat: 51.5, Lon: -0.1, RadiusNM: 100}},
		PollInterval:     time.Hour,
		HTTPTimeout:      2 * time.Second,
		MaxRetries:       2,
		RetryBase:        time.Millisecond,
		MaxBackoff:       5 * time.Millisecond,
		BreakerThreshold: 10,
		BreakerCooldown:  time.Minute,
		MinRequestGap:    time.Nanosecond,
		Now:              (&fakeClock{t: time.Unix(1700000000, 0)}).Now,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

const validFeed = `{"ac":[{"hex":"a1b2c3","flight":"SKW1 ","alt_baro":35000,"gs":450.5,"lat":51.1,"lon":-0.2,"seen_pos":1.25,"now":1700000000.5},{"hex":"d4e5f6","alt_baro":"ground","gs":0.0,"lat":40.7,"lon":-74.0,"seen_pos":0.5,"now":1700000000.5}],"msg":"No error","now":1700000000.5,"total":2}`

func TestFetchValidFeed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.URL.Path; got != "/v2/point/51.5/-0.1/100" {
			t.Errorf("path = %q", got)
		}
		if ua := r.Header.Get("User-Agent"); !strings.Contains(ua, "skystream") {
			t.Errorf("user agent = %q", ua)
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, validFeed)
	}))
	defer srv.Close()

	c := testClient(t, srv.URL, nil)
	envs, notModified, err := c.FetchRegion(context.Background(), c.Regions()[0])
	if err != nil {
		t.Fatalf("FetchRegion: %v", err)
	}
	if notModified {
		t.Fatal("expected a fresh response")
	}
	if len(envs) != 2 {
		t.Fatalf("envelopes = %d, want 2", len(envs))
	}

	first := envs[0]
	if first.ICAO24 != "a1b2c3" || first.Source != "adsb.lol:test" {
		t.Errorf("envelope identity = %q/%q", first.ICAO24, first.Source)
	}
	wantRaw := `{"hex":"a1b2c3","flight":"SKW1 ","alt_baro":35000,"gs":450.5,"lat":51.1,"lon":-0.2,"seen_pos":1.25,"now":1700000000.5}`
	if string(first.RawPayload) != wantRaw {
		t.Errorf("raw payload changed:\n got %s\nwant %s", first.RawPayload, wantRaw)
	}
	wantTime := time.Unix(0, int64(1700000000.5*float64(time.Second)))
	if first.EventTimeNS != wantTime.UnixNano() {
		t.Errorf("event time = %d, want %d", first.EventTimeNS, wantTime.UnixNano())
	}
	if first.EventID != model.DeterministicEventID("", "a1b2c3", wantTime, first.RawPayload) {
		t.Errorf("event id = %q", first.EventID)
	}
	if err := first.Validate(); err != nil {
		t.Errorf("envelope invalid: %v", err)
	}
	if second := envs[1]; second.ICAO24 != "d4e5f6" {
		t.Errorf("second icao24 = %q", second.ICAO24)
	}
}

func TestFetchETagNotModified(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("If-None-Match") == `"v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"v1"`)
		io.WriteString(w, validFeed)
	}))
	defer srv.Close()

	c := testClient(t, srv.URL, nil)
	ctx := context.Background()

	if _, notModified, err := c.FetchRegion(ctx, c.Regions()[0]); err != nil || notModified {
		t.Fatalf("first fetch = %v/%v", notModified, err)
	}
	envs, notModified, err := c.FetchRegion(ctx, c.Regions()[0])
	if err != nil {
		t.Fatalf("second fetch: %v", err)
	}
	if !notModified || len(envs) != 0 {
		t.Errorf("second fetch = %v/%d, want not modified with no envelopes", notModified, len(envs))
	}
	if calls.Load() != 2 {
		t.Errorf("calls = %d, want 2", calls.Load())
	}
}

func TestFetchRateLimitRetries(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		io.WriteString(w, validFeed)
	}))
	defer srv.Close()

	c := testClient(t, srv.URL, nil)
	envs, _, err := c.FetchRegion(context.Background(), c.Regions()[0])
	if err != nil {
		t.Fatalf("FetchRegion: %v", err)
	}
	if len(envs) != 2 || calls.Load() != 2 {
		t.Errorf("envs/calls = %d/%d, want 2/2", len(envs), calls.Load())
	}
}

func TestFetchCircuitBreakerTrips(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	clock := &fakeClock{t: time.Unix(1700000000, 0)}
	c := testClient(t, srv.URL, func(cfg *Config) {
		cfg.MaxRetries = 1
		cfg.BreakerThreshold = 2
		cfg.BreakerCooldown = time.Minute
		cfg.Now = clock.Now
	})
	ctx := context.Background()

	for i := 0; i < 2; i++ {
		if _, _, err := c.FetchRegion(ctx, c.Regions()[0]); err == nil {
			t.Fatalf("fetch %d: expected error", i+1)
		}
	}
	before := calls.Load()

	_, _, err := c.FetchRegion(ctx, c.Regions()[0])
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("third fetch error = %v, want ErrCircuitOpen", err)
	}
	if calls.Load() != before {
		t.Errorf("breaker open but upstream was called")
	}

	clock.Advance(2 * time.Minute)
	if _, _, err := c.FetchRegion(ctx, c.Regions()[0]); errors.Is(err, ErrCircuitOpen) {
		t.Errorf("breaker should allow a probe after cooldown")
	}
}

func TestFetchMalformedResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"ac": [`)
	}))
	defer srv.Close()

	c := testClient(t, srv.URL, nil)
	_, _, err := c.FetchRegion(context.Background(), c.Regions()[0])
	if err == nil || !strings.Contains(err.Error(), "decode feed") {
		t.Fatalf("error = %v, want decode failure", err)
	}
}

func TestFetchSkipsMalformedAircraft(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"ac":[{"hex":"nothex"},{"hex":"~27a9d6"},{"hex":"a1b2c3","seen_pos":0}],"now":1700000000}`)
	}))
	defer srv.Close()

	c := testClient(t, srv.URL, nil)
	envs, _, err := c.FetchRegion(context.Background(), c.Regions()[0])
	if err != nil {
		t.Fatalf("FetchRegion: %v", err)
	}
	if len(envs) != 1 || envs[0].ICAO24 != "a1b2c3" {
		t.Fatalf("envelopes = %+v, want only a1b2c3", envs)
	}
}

func TestParseFeedSkipsBadEntries(t *testing.T) {
	body := []byte(`{"ac":[123,{"hex":"a1b2c3","seen_pos":0}],"now":1700000000}`)
	envs, skipped, err := parseFeed(body, Region{Name: "test"}, time.Unix(1700000000, 0))
	if err != nil {
		t.Fatalf("parseFeed: %v", err)
	}
	if len(envs) != 1 || skipped != 1 {
		t.Errorf("envs/skipped = %d/%d, want 1/1", len(envs), skipped)
	}
}

func TestFetchPermanent4xx(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	c := testClient(t, srv.URL, nil)
	_, _, err := c.FetchRegion(context.Background(), c.Regions()[0])
	if err == nil || !strings.Contains(err.Error(), "404") {
		t.Fatalf("error = %v, want 404", err)
	}
	if calls.Load() != 1 {
		t.Errorf("calls = %d, want no retries", calls.Load())
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Unix(1700000000, 0)
	if got := parseRetryAfter("3", now); got != 3*time.Second {
		t.Errorf("seconds = %v", got)
	}
	if got := parseRetryAfter("", now); got != 0 {
		t.Errorf("empty = %v", got)
	}
	at := now.Add(2 * time.Second).UTC().Format(http.TimeFormat)
	if got := parseRetryAfter(at, now); got != 2*time.Second {
		t.Errorf("http date = %v", got)
	}
}

func TestBreakerTransitions(t *testing.T) {
	clock := &fakeClock{t: time.Unix(0, 0)}
	b := newBreaker(2, time.Minute, clock.Now)
	if err := b.Allow(); err != nil {
		t.Fatalf("fresh breaker: %v", err)
	}
	b.Failure()
	if err := b.Allow(); err != nil {
		t.Fatalf("one failure: %v", err)
	}
	b.Failure()
	if err := b.Allow(); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("after threshold: %v", err)
	}
	clock.Advance(time.Minute + time.Second)
	if err := b.Allow(); err != nil {
		t.Fatalf("after cooldown: %v", err)
	}
	b.Success()
	if err := b.Allow(); err != nil {
		t.Fatalf("after success: %v", err)
	}
}

func TestClientValidation(t *testing.T) {
	_, err := New(Config{BaseURL: "ftp://example.com"})
	if err == nil || !strings.Contains(err.Error(), "base url") {
		t.Errorf("bad base url error = %v", err)
	}
	_, err = New(Config{Regions: []Region{{Name: "x", Lat: 100, RadiusNM: 10}}})
	if err == nil || !strings.Contains(err.Error(), "lat") {
		t.Errorf("bad region error = %v", err)
	}
}

func TestRunPollsUntilCancel(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		fmt.Fprintf(w, `{"ac":[{"hex":"a1b2c3","seen_pos":0,"now":1700000000}],"now":1700000000}`)
	}))
	defer srv.Close()

	c := testClient(t, srv.URL, func(cfg *Config) {
		cfg.PollInterval = 10 * time.Millisecond
	})
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan TelemetryEnvelope, 8)

	done := make(chan error, 1)
	go func() { done <- c.Run(ctx, out) }()

	var got int
	for got < 3 {
		select {
		case <-out:
			got++
		case <-time.After(2 * time.Second):
			cancel()
			t.Fatalf("timed out after %d envelopes", got)
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Errorf("Run error = %v, want context canceled", err)
	}
}

func TestPublishEnvelopesKeysAndStamps(t *testing.T) {
	envs := []TelemetryEnvelope{
		{
			EventID:      model.DeterministicEventID("", "a1b2c3", time.Unix(1700000000, 0), []byte(`{"hex":"a1b2c3","alt_baro":35000}`)),
			ICAO24:       "a1b2c3",
			Source:       "test",
			IngestedAtNS: 1700000000000000001,
			EventTimeNS:  1700000000000000000,
			RawPayload:   []byte(`{"hex":"a1b2c3","alt_baro":35000}`),
		},
		{
			EventID:      model.DeterministicEventID("", "d4e5f6", time.Unix(1700000000, 0), []byte(`{"hex":"d4e5f6","alt_baro":"ground"}`)),
			ICAO24:       "d4e5f6",
			Source:       "test",
			IngestedAtNS: 1700000000000000001,
			EventTimeNS:  1700000000000000000,
			RawPayload:   []byte(`{"hex":"d4e5f6","alt_baro":"ground"}`),
		},
	}

	pub := &fakePublisher{}
	n, err := PublishEnvelopes(context.Background(), pub, envs)
	if err != nil {
		t.Fatalf("PublishEnvelopes: %v", err)
	}
	if n != 2 || len(pub.keys) != 2 {
		t.Fatalf("published = %d/%d", n, len(pub.keys))
	}
	if pub.keys[0] != "a1b2c3" || pub.keys[1] != "d4e5f6" {
		t.Errorf("partition keys = %v", pub.keys)
	}

	var decoded TelemetryEnvelope
	if err := json.Unmarshal(pub.values[0], &decoded); err != nil {
		t.Fatalf("unmarshal published envelope: %v", err)
	}
	if decoded.EventID != envs[0].EventID || string(decoded.RawPayload) != string(envs[0].RawPayload) {
		t.Errorf("published envelope changed: %+v", decoded)
	}
}

func TestPublishEnvelopesRejectsInvalid(t *testing.T) {
	pub := &fakePublisher{}
	_, err := PublishEnvelopes(context.Background(), pub, []TelemetryEnvelope{{ICAO24: "bad"}})
	if err == nil {
		t.Fatal("expected validation error")
	}
	if len(pub.keys) != 0 {
		t.Errorf("published %d records before validation failure", len(pub.keys))
	}
}

type fakePublisher struct {
	keys   []string
	values [][]byte
	err    error
}

func (f *fakePublisher) Publish(_ context.Context, key string, value []byte) error {
	if f.err != nil {
		return f.err
	}
	f.keys = append(f.keys, key)
	f.values = append(f.values, append([]byte(nil), value...))
	return nil
}

func TestFetchMillisecondTimestamp(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"ac":[{"hex":"a1b2c3","seen_pos":0.5,"now":1797098271501}],"now":1797098271501}`)
	}))
	defer srv.Close()

	c := testClient(t, srv.URL, nil)
	envs, _, err := c.FetchRegion(context.Background(), c.Regions()[0])
	if err != nil {
		t.Fatalf("FetchRegion: %v", err)
	}
	want := time.Unix(0, 1797098271501*int64(time.Millisecond))
	if envs[0].EventTimeNS != want.UnixNano() {
		t.Errorf("event time = %v, want %v", time.Unix(0, envs[0].EventTimeNS), want)
	}
}

func TestProbeAndMalformedResponsesDoNotSuppressSnapshot(t *testing.T) {
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Header.Get("If-None-Match") != "" {
			w.WriteHeader(304)
			return
		}
		w.Header().Set("ETag", `"v1"`)
		if calls == 2 {
			fmt.Fprint(w, "{")
			return
		}
		fmt.Fprint(w, validFeed)
	}))
	defer srv.Close()
	c := testClient(t, srv.URL, nil)
	ctx := context.Background()
	if err := c.Probe(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.FetchRegion(ctx, c.regions[0]); err == nil {
		t.Fatal("expected malformed feed")
	}
	rows, nm, err := c.FetchRegion(ctx, c.regions[0])
	if err != nil || nm || len(rows) != 2 {
		t.Fatal(err, nm, len(rows))
	}
}

func TestPayloadIdentityAndTimestampBounds(t *testing.T) {
	rows, _, err := parseFeed([]byte(`{"now":1700000000000,"ac":[{"hex":"abc123","lat":1},{"hex":"abc123","lat":2}]}`), DefaultRegions[0], time.Now())
	if err != nil || len(rows) != 2 || rows[0].EventID == rows[1].EventID {
		t.Fatal(rows, err)
	}
	if !ParseObservedTime(1700000000000).Equal(ParseObservedTime(1700000000)) || !ParseObservedTime(1e18).IsZero() {
		t.Fatal("timestamp policy")
	}
}
