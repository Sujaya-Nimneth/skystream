package dashboard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"
)

// DataSource is the read surface used by the HTTP handlers.
type DataSource interface {
	Summary(ctx context.Context) (Summary, error)
	Latency(ctx context.Context, window time.Duration) ([]LatencyPoint, error)
	Drift(ctx context.Context, limit int) ([]DriftEvent, error)
	DLQ(ctx context.Context, limit int) ([]DLQEvent, error)
	FlightStats(ctx context.Context) (FlightStats, error)
}

// Server exposes REST, SSE, and the embedded UI.
type Server struct {
	source DataSource
	hub    *Hub
	static http.Handler
	logger *slog.Logger
}

// NewServer builds the HTTP layer.
func NewServer(source DataSource, hub *Hub, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		source: source,
		hub:    hub,
		static: staticHandler(),
		logger: logger,
	}
}

// Handler returns the root mux.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/summary", s.handleSummary)
	mux.HandleFunc("/api/latency", s.handleLatency)
	mux.HandleFunc("/api/drift", s.handleDrift)
	mux.HandleFunc("/api/dlq", s.handleDLQ)
	mux.HandleFunc("/api/flights/stats", s.handleFlights)
	mux.HandleFunc("/api/stream", s.handleStream)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprintln(w, "ready")
	})
	mux.Handle("/", s.static)
	return mux
}

func (s *Server) handleSummary(w http.ResponseWriter, r *http.Request) {
	if !requireGET(w, r) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	summary, err := s.source.Summary(ctx)
	if err != nil {
		s.writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	writeJSON(w, http.StatusOK, summary)
}

func (s *Server) handleLatency(w http.ResponseWriter, r *http.Request) {
	if !requireGET(w, r) {
		return
	}
	window, err := parseWindow(r)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	points, err := s.source.Latency(ctx, window)
	if err != nil {
		s.writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	if points == nil {
		points = []LatencyPoint{}
	}
	writeJSON(w, http.StatusOK, points)
}

func (s *Server) handleDrift(w http.ResponseWriter, r *http.Request) {
	if !requireGET(w, r) {
		return
	}
	limit, err := parseLimit(r, 50)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	events, err := s.source.Drift(ctx, limit)
	if err != nil {
		s.writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	if events == nil {
		events = []DriftEvent{}
	}
	writeJSON(w, http.StatusOK, events)
}

func (s *Server) handleDLQ(w http.ResponseWriter, r *http.Request) {
	if !requireGET(w, r) {
		return
	}
	limit, err := parseLimit(r, 25)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	events, err := s.source.DLQ(ctx, limit)
	if err != nil {
		s.writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	if events == nil {
		events = []DLQEvent{}
	}
	writeJSON(w, http.StatusOK, events)
}

func (s *Server) handleFlights(w http.ResponseWriter, r *http.Request) {
	if !requireGET(w, r) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	stats, err := s.source.FlightStats(ctx)
	if err != nil {
		s.writeError(w, http.StatusServiceUnavailable, err)
		return
	}
	writeJSON(w, http.StatusOK, stats)
}

func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	headers := w.Header()
	headers.Set("Content-Type", "text/event-stream")
	headers.Set("Cache-Control", "no-cache")
	headers.Set("Connection", "keep-alive")
	headers.Set("X-Accel-Buffering", "no")

	ch, cancel := s.hub.Subscribe()
	defer cancel()

	fmt.Fprint(w, "retry: 2000\n\n")
	flusher.Flush()

	for {
		select {
		case <-r.Context().Done():
			return
		case payload, ok := <-ch:
			if !ok {
				return
			}
			if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (s *Server) writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}

func requireGET(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodGet {
		return true
	}
	w.Header().Set("Allow", http.MethodGet)
	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	return false
}

func parseWindow(r *http.Request) (time.Duration, error) {
	value := r.URL.Query().Get("window")
	if value == "" {
		return 15 * time.Minute, nil
	}
	window, err := time.ParseDuration(value)
	if err != nil || window < time.Minute || window > 24*time.Hour {
		return 0, errors.New("window must be a duration between 1m and 24h")
	}
	return window, nil
}

func parseLimit(r *http.Request, def int) (int, error) {
	value := r.URL.Query().Get("limit")
	if value == "" {
		return def, nil
	}
	limit, err := strconv.Atoi(value)
	if err != nil || limit <= 0 {
		return 0, errors.New("limit must be a positive integer")
	}
	return limit, nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	blob, err := json.Marshal(value)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"encode response"}`))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(blob, '\n'))
}
