package schema

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"skystream/internal/model"
)

func sampleDrift() Drift {
	return Drift{
		Kind:         model.DriftTypeMismatch,
		FieldPath:    "lat",
		ExpectedType: "number|null",
		ObservedType: "string",
		SampleValue:  "51.1",
	}
}

func TestDeduplicatorAggregatesBurst(t *testing.T) {
	d := NewDeduplicator(30 * time.Second)
	start := time.Unix(1700000000, 0)
	drift := sampleDrift()

	for i := 0; i < 10_000; i++ {
		drift.SampleValue = fmt.Sprintf("51.%d", i)
		if _, ok := d.Observe(drift, start.Add(time.Duration(i)*time.Millisecond)); ok {
			t.Fatalf("alert emitted inside the window at %d", i)
		}
	}
	if got := d.Pending(); got != 1 {
		t.Fatalf("pending = %d, want 1", got)
	}

	alerts := d.Flush(start.Add(time.Minute), false)
	if len(alerts) != 1 {
		t.Fatalf("alerts = %d, want 1", len(alerts))
	}
	if alerts[0].Count != 10_000 {
		t.Errorf("count = %d, want 10000", alerts[0].Count)
	}
	if alerts[0].FieldPath != "lat" || alerts[0].Kind != model.DriftTypeMismatch {
		t.Errorf("alert = %+v", alerts[0])
	}
	if got := d.Pending(); got != 0 {
		t.Errorf("pending after flush = %d", got)
	}
}

func TestDeduplicatorWindowRollover(t *testing.T) {
	d := NewDeduplicator(30 * time.Second)
	start := time.Unix(1700000000, 0)
	drift := sampleDrift()

	if _, ok := d.Observe(drift, start); ok {
		t.Fatal("unexpected alert on first observation")
	}
	summary, ok := d.Observe(drift, start.Add(31*time.Second))
	if !ok {
		t.Fatal("expected summary after window elapsed")
	}
	if summary.Count != 1 || !summary.FirstSeen.Equal(start) {
		t.Errorf("summary = %+v", summary)
	}

	if _, ok := d.Observe(drift, start.Add(32*time.Second)); ok {
		t.Fatal("new window should aggregate")
	}
	alerts := d.Flush(start.Add(62*time.Second), false)
	if len(alerts) != 1 || alerts[0].Count != 2 {
		t.Fatalf("alerts = %+v, want one with count 2", alerts)
	}
}

func TestDeduplicatorSeparatesSignatures(t *testing.T) {
	d := NewDeduplicator(time.Minute)
	start := time.Unix(1700000000, 0)

	lat := sampleDrift()
	lon := lat
	lon.FieldPath = "lon"
	kind := lat
	kind.Kind = model.DriftNewField

	for _, drift := range []Drift{lat, lon, kind} {
		d.Observe(drift, start)
	}
	if got := d.Pending(); got != 3 {
		t.Fatalf("pending = %d, want 3", got)
	}
	alerts := d.Flush(start.Add(time.Minute), true)
	if len(alerts) != 3 {
		t.Fatalf("alerts = %d, want 3", len(alerts))
	}
}

func TestDeduplicatorFlushRespectsWindow(t *testing.T) {
	d := NewDeduplicator(30 * time.Second)
	start := time.Unix(1700000000, 0)
	d.Observe(sampleDrift(), start)

	if alerts := d.Flush(start.Add(10*time.Second), false); len(alerts) != 0 {
		t.Fatalf("early flush returned %d alerts", len(alerts))
	}
	if alerts := d.Flush(start.Add(30*time.Second), false); len(alerts) != 1 {
		t.Fatalf("window-boundary flush returned %d alerts", len(alerts))
	}
}

func TestDeduplicatorConcurrent(t *testing.T) {
	d := NewDeduplicator(time.Hour)
	start := time.Unix(1700000000, 0)
	drift := sampleDrift()

	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				d.Observe(drift, start)
			}
		}()
	}
	wg.Wait()

	alerts := d.Flush(start.Add(time.Hour), true)
	if len(alerts) != 1 || alerts[0].Count != 8000 {
		t.Fatalf("alerts = %+v, want one with count 8000", alerts)
	}
}
