package dashboard

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// Hub fans one JSON snapshot out to every SSE subscriber. Slow subscribers drop
// frames instead of blocking the producer.
type Hub struct {
	mu   sync.Mutex
	subs map[uint64]chan []byte
	next uint64
}

// NewHub builds an empty hub.
func NewHub() *Hub {
	return &Hub{subs: make(map[uint64]chan []byte)}
}

// Subscribe registers a subscriber. The returned cancel function removes it and
// closes the channel; it is safe to call more than once.
func (h *Hub) Subscribe() (<-chan []byte, func()) {
	ch := make(chan []byte, 8)

	h.mu.Lock()
	id := h.next
	h.next++
	h.subs[id] = ch
	h.mu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			h.mu.Lock()
			if existing, ok := h.subs[id]; ok {
				delete(h.subs, id)
				close(existing)
			}
			h.mu.Unlock()
		})
	}
	return ch, cancel
}

// Broadcast sends payload to every subscriber without blocking.
func (h *Hub) Broadcast(payload []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, ch := range h.subs {
		select {
		case ch <- payload:
		default:
		}
	}
}

// Subscribers reports the current subscriber count.
func (h *Hub) Subscribers() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
}

// Run publishes a snapshot immediately and then once per interval.
func (h *Hub) Run(ctx context.Context, interval time.Duration, produce func(context.Context) ([]byte, error), logger *slog.Logger) {
	if interval <= 0 {
		interval = time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	h.publish(ctx, produce, logger)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.publish(ctx, produce, logger)
		}
	}
}

func (h *Hub) publish(ctx context.Context, produce func(context.Context) ([]byte, error), logger *slog.Logger) {
	publishCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	payload, err := produce(publishCtx)
	if err != nil {
		logger.Warn("dashboard snapshot failed", "error", err)
		return
	}
	h.Broadcast(payload)
}
