package schema

import (
	"sort"
	"strings"
	"sync"
	"time"

	"skystream/internal/model"
)

// DefaultDedupWindow is the aggregation window applied when none is supplied.
const DefaultDedupWindow = 30 * time.Second

// Alert is a summarized drift signature covering every occurrence inside one
// aggregation window.
type Alert struct {
	Signature    string
	Kind         model.DriftKind
	FieldPath    string
	ExpectedType string
	ObservedType string
	SampleValue  string
	Count        int
	FirstSeen    time.Time
	LastSeen     time.Time
}

// Signature identifies a drift independently of the sample value so bursts
// aggregate into one alert.
func Signature(d Drift) string {
	return strings.Join([]string{string(d.Kind), d.FieldPath, d.ExpectedType, d.ObservedType}, "|")
}

// Deduplicator aggregates identical drift signatures. Observe returns an alert
// only when a signature's window closes; Flush drains the rest.
type Deduplicator struct {
	window  time.Duration
	mu      sync.Mutex
	entries map[string]*Alert
}

// NewDeduplicator builds a deduplicator. Non-positive windows use the 30s
// default.
func NewDeduplicator(window time.Duration) *Deduplicator {
	if window <= 0 {
		window = DefaultDedupWindow
	}
	return &Deduplicator{
		window:  window,
		entries: make(map[string]*Alert),
	}
}

// Observe records a drift at now. It returns a summarized alert when an
// existing window for the same signature has elapsed.
func (d *Deduplicator) Observe(drift Drift, now time.Time) (Alert, bool) {
	sig := Signature(drift)

	d.mu.Lock()
	defer d.mu.Unlock()

	if existing, ok := d.entries[sig]; ok {
		if now.Sub(existing.FirstSeen) < d.window {
			existing.Count++
			existing.LastSeen = now
			return Alert{}, false
		}
		summary := *existing
		d.entries[sig] = newAlert(sig, drift, now)
		return summary, true
	}

	d.entries[sig] = newAlert(sig, drift, now)
	return Alert{}, false
}

// Flush returns alerts whose windows have elapsed, or every pending alert when
// force is true, and removes them.
func (d *Deduplicator) Flush(now time.Time, force bool) []Alert {
	d.mu.Lock()
	defer d.mu.Unlock()

	alerts := make([]Alert, 0, len(d.entries))
	for sig, entry := range d.entries {
		if force || now.Sub(entry.FirstSeen) >= d.window {
			alerts = append(alerts, *entry)
			delete(d.entries, sig)
		}
	}
	sort.Slice(alerts, func(i, j int) bool {
		if alerts[i].FirstSeen.Equal(alerts[j].FirstSeen) {
			return alerts[i].Signature < alerts[j].Signature
		}
		return alerts[i].FirstSeen.Before(alerts[j].FirstSeen)
	})
	return alerts
}

// Pending reports how many signatures are currently aggregating.
func (d *Deduplicator) Pending() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.entries)
}

func newAlert(sig string, drift Drift, now time.Time) *Alert {
	return &Alert{
		Signature:    sig,
		Kind:         drift.Kind,
		FieldPath:    drift.FieldPath,
		ExpectedType: drift.ExpectedType,
		ObservedType: drift.ObservedType,
		SampleValue:  drift.SampleValue,
		Count:        1,
		FirstSeen:    now,
		LastSeen:     now,
	}
}
