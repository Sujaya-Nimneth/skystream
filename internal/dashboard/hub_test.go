package dashboard

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

func TestHubFanOut(t *testing.T) {
	hub := NewHub()
	ch1, cancel1 := hub.Subscribe()
	ch2, cancel2 := hub.Subscribe()
	defer cancel1()
	defer cancel2()

	hub.Broadcast([]byte(`{"n":1}`))
	for i, ch := range []<-chan []byte{ch1, ch2} {
		select {
		case msg := <-ch:
			if string(msg) != `{"n":1}` {
				t.Errorf("subscriber %d = %s", i, msg)
			}
		case <-time.After(time.Second):
			t.Fatalf("subscriber %d received nothing", i)
		}
	}
}

func TestHubDisconnectCleanup(t *testing.T) {
	hub := NewHub()
	ch1, cancel1 := hub.Subscribe()
	ch2, cancel2 := hub.Subscribe()
	defer cancel2()

	cancel1()
	if got := hub.Subscribers(); got != 1 {
		t.Fatalf("subscribers = %d, want 1", got)
	}
	if _, ok := <-ch1; ok {
		t.Error("cancelled subscriber channel should be closed")
	}

	hub.Broadcast([]byte(`{"n":2}`))
	select {
	case msg := <-ch2:
		if string(msg) != `{"n":2}` {
			t.Errorf("remaining subscriber = %s", msg)
		}
	case <-time.After(time.Second):
		t.Fatal("remaining subscriber received nothing")
	}

	cancel1()
	if got := hub.Subscribers(); got != 1 {
		t.Errorf("double cancel changed subscriber count: %d", got)
	}
}

func TestHubSlowSubscriberDropsFrames(t *testing.T) {
	hub := NewHub()
	ch, cancel := hub.Subscribe()
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			hub.Broadcast([]byte(`{"n":1}`))
		}
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Broadcast blocked on a slow subscriber")
	}

	// The channel holds eight frames and drops the rest.
	if got := len(ch); got != 8 {
		t.Errorf("buffered frames = %d, want 8", got)
	}
}

func TestHubRun(t *testing.T) {
	hub := NewHub()
	ch, cancel := hub.Subscribe()
	defer cancel()

	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		hub.Run(ctx, 5*time.Millisecond, func(context.Context) ([]byte, error) {
			return []byte(`{"tick":true}`), nil
		}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}()

	select {
	case msg := <-ch:
		if string(msg) != `{"tick":true}` {
			t.Errorf("message = %s", msg)
		}
	case <-time.After(time.Second):
		t.Fatal("Run produced nothing")
	}
	stop()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not stop")
	}
}

func TestHubConcurrent(t *testing.T) {
	hub := NewHub()
	var wg sync.WaitGroup

	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				ch, cancel := hub.Subscribe()
				hub.Broadcast([]byte(`{"n":1}`))
				select {
				case <-ch:
				default:
				}
				cancel()
			}
		}()
	}
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				hub.Broadcast([]byte(`{"n":1}`))
				_ = hub.Subscribers()
			}
		}()
	}
	wg.Wait()
	if got := hub.Subscribers(); got != 0 {
		t.Errorf("subscribers after cleanup = %d", got)
	}
}
