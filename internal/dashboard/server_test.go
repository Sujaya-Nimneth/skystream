package dashboard

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeSource struct {
	mu         sync.Mutex
	summary    Summary
	latency    []LatencyPoint
	drift      []DriftEvent
	dlq        []DLQEvent
	flights    FlightStats
	err        error
	window     time.Duration
	driftLimit int
	dlqLimit   int
}

func (f *fakeSource) Summary(context.Context) (Summary, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.summary, f.err
}

func (f *fakeSource) Latency(_ context.Context, window time.Duration) ([]LatencyPoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.window = window
	return f.latency, f.err
}

func (f *fakeSource) Drift(_ context.Context, limit int) ([]DriftEvent, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.driftLimit = limit
	return f.drift, f.err
}

func (f *fakeSource) DLQ(_ context.Context, limit int) ([]DLQEvent, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dlqLimit = limit
	return f.dlq, f.err
}

func (f *fakeSource) FlightStats(context.Context) (FlightStats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.flights, f.err
}

func sampleSource() *fakeSource {
	return &fakeSource{
		summary: Summary{
			ThroughputEPS:   42.5,
			LatencyP50MS:    3.1,
			LatencyP95MS:    9.4,
			LatencyP99MS:    21.7,
			TotalLag:        17,
			DLQErrorRatePct: 0.25,
			ActiveAircraft:  123,
			EventsPersisted: 900,
			DLQEvents:       2,
			UpdatedAt:       time.Unix(1700000000, 0),
		},
		latency: []LatencyPoint{
			{Minute: time.Unix(1700000000, 0), P50: 3, P95: 9, P99: 20, Events: 600, EPS: 10},
			{Minute: time.Unix(1700000060, 0), P50: 4, P95: 11, P99: 25, Events: 900, EPS: 15},
		},
		drift: []DriftEvent{{
			DriftTime:       time.Unix(1700000000, 0),
			FieldPath:       "alt_baro",
			Kind:            "type_mismatch",
			ExpectedType:    "number",
			ObservedType:    "string",
			SampleValue:     `"35000"`,
			OccurrenceCount: 42,
		}},
		dlq: []DLQEvent{{
			FailedAt:      time.Unix(1700000000, 0),
			Topic:         "telemetry.raw",
			Partition:     3,
			Offset:        99,
			ErrorCategory: "malformed_json",
			ErrorMessage:  "unexpected end of JSON input",
			RawPayload:    `{"hex":`,
			PayloadBytes:  8,
			Truncated:     false,
		}},
		flights: FlightStats{
			ActiveAircraft: 123,
			OnGround:       7,
			Airborne:       116,
			AvgAltitudeFt:  28400,
			Top:            []AircraftStat{{ICAO24: "a1b2c3", Events: 44}},
		},
	}
}

func newTestServer(t *testing.T, source DataSource) *httptest.Server {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return httptest.NewServer(NewServer(source, NewHub(), logger).Handler())
}

func getJSON[T any](t *testing.T, url string) T {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status = %d", url, resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("content type = %q", ct)
	}
	var value T
	if err := json.NewDecoder(resp.Body).Decode(&value); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return value
}

func TestAPISummary(t *testing.T) {
	source := sampleSource()
	srv := newTestServer(t, source)
	defer srv.Close()

	got := getJSON[Summary](t, srv.URL+"/api/summary")
	if got.ThroughputEPS != 42.5 || got.TotalLag != 17 || got.ActiveAircraft != 123 {
		t.Errorf("summary = %+v", got)
	}
}

func TestAPILatencyWindow(t *testing.T) {
	source := sampleSource()
	srv := newTestServer(t, source)
	defer srv.Close()

	points := getJSON[[]LatencyPoint](t, srv.URL+"/api/latency?window=30m")
	if len(points) != 2 {
		t.Fatalf("points = %d", len(points))
	}
	source.mu.Lock()
	window := source.window
	source.mu.Unlock()
	if window != 30*time.Minute {
		t.Errorf("window = %v", window)
	}

	resp, err := http.Get(srv.URL + "/api/latency?window=nope")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("invalid window status = %d", resp.StatusCode)
	}
}

func TestAPIDriftAndDLQLimits(t *testing.T) {
	source := sampleSource()
	srv := newTestServer(t, source)
	defer srv.Close()

	drift := getJSON[[]DriftEvent](t, srv.URL+"/api/drift?limit=7")
	if len(drift) != 1 || drift[0].Kind != "type_mismatch" {
		t.Errorf("drift = %+v", drift)
	}
	dlq := getJSON[[]DLQEvent](t, srv.URL+"/api/dlq")
	if len(dlq) != 1 || dlq[0].Partition != 3 {
		t.Errorf("dlq = %+v", dlq)
	}

	source.mu.Lock()
	driftLimit, dlqLimit := source.driftLimit, source.dlqLimit
	source.mu.Unlock()
	if driftLimit != 7 {
		t.Errorf("drift limit = %d", driftLimit)
	}
	if dlqLimit != 25 {
		t.Errorf("dlq default limit = %d", dlqLimit)
	}

	resp, err := http.Get(srv.URL + "/api/drift?limit=zero")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("invalid limit status = %d", resp.StatusCode)
	}
}

func TestAPIFlights(t *testing.T) {
	srv := newTestServer(t, sampleSource())
	defer srv.Close()

	stats := getJSON[FlightStats](t, srv.URL+"/api/flights/stats")
	if stats.ActiveAircraft != 123 || stats.Airborne != 116 || len(stats.Top) != 1 {
		t.Errorf("stats = %+v", stats)
	}
}

func TestAPIErrors(t *testing.T) {
	source := sampleSource()
	source.err = errors.New("clickhouse unavailable")
	srv := newTestServer(t, source)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/summary")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("status = %d", resp.StatusCode)
	}
	var body map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || body["error"] == "" {
		t.Errorf("error body = %v/%v", body, err)
	}
}

func TestAPIMethodNotAllowed(t *testing.T) {
	srv := newTestServer(t, sampleSource())
	defer srv.Close()

	resp, err := http.Post(srv.URL+"/api/summary", "application/json", nil)
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("status = %d", resp.StatusCode)
	}
}

func TestStaticIndex(t *testing.T) {
	srv := newTestServer(t, sampleSource())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	for _, want := range []string{"skystream", "Pre-send latency &amp; throughput", "/app.js"} {
		if !strings.Contains(string(body), want) {
			t.Errorf("index missing %q", want)
		}
	}
}

func TestSSEStream(t *testing.T) {
	hub := NewHub()
	srv := httptest.NewServer(NewServer(sampleSource(), hub, slog.New(slog.NewTextHandler(io.Discard, nil))).Handler())
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/stream", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("stream: %v", err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("content type = %q", ct)
	}

	deadline := time.Now().Add(2 * time.Second)
	for hub.Subscribers() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if hub.Subscribers() == 0 {
		t.Fatal("handler did not subscribe")
	}
	hub.Broadcast([]byte(`{"summary":{"throughput_eps":7}}`))

	reader := bufio.NewReader(resp.Body)
	found := false
	for i := 0; i < 10; i++ {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if strings.HasPrefix(line, "data: ") {
			if !strings.Contains(line, `"throughput_eps":7`) {
				t.Errorf("frame = %q", line)
			}
			found = true
			break
		}
	}
	if !found {
		t.Fatal("no SSE data frame received")
	}

	cancel()
	deadline = time.Now().Add(2 * time.Second)
	for hub.Subscribers() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := hub.Subscribers(); got != 0 {
		t.Errorf("subscribers after disconnect = %d", got)
	}
}
