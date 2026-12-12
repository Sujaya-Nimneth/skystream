package adsb

import (
	"strings"
	"testing"
	"time"
)

func TestEventIDDeterministic(t *testing.T) {
	at := time.Unix(1700000000, 123456789)
	base := EventID("a1b2c3", 1.25, at)
	if got := EventID("A1B2C3", 1.25, at); got != base {
		t.Errorf("icao24 case changed the id: %s vs %s", got, base)
	}
	if len(base) != 32 {
		t.Errorf("id length = %d", len(base))
	}
	for name, got := range map[string]string{
		"different aircraft": EventID("d4e5f6", 1.25, at),
		"different seen_pos": EventID("a1b2c3", 1.5, at),
		"different time":     EventID("a1b2c3", 1.25, at.Add(time.Millisecond)),
	} {
		if got == base {
			t.Errorf("%s produced the same id", name)
		}
	}
}

func TestEnvelopeValidate(t *testing.T) {
	valid := TelemetryEnvelope{
		EventID:      EventID("a1b2c3", 0, time.Unix(1700000000, 0)),
		ICAO24:       "a1b2c3",
		Source:       "test",
		IngestedAtNS: 1700000000000000000,
		EventTimeNS:  1700000000000000000,
		RawPayload:   []byte(`{"hex":"a1b2c3"}`),
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid envelope rejected: %v", err)
	}

	tests := []struct {
		name   string
		mutate func(*TelemetryEnvelope)
		want   string
	}{
		{"bad event id", func(e *TelemetryEnvelope) { e.EventID = "short" }, "event_id"},
		{"bad icao", func(e *TelemetryEnvelope) { e.ICAO24 = "zzz" }, "icao24"},
		{"no source", func(e *TelemetryEnvelope) { e.Source = "" }, "source"},
		{"no ingest", func(e *TelemetryEnvelope) { e.IngestedAtNS = 0 }, "ingested_at_ns"},
		{"no event time", func(e *TelemetryEnvelope) { e.EventTimeNS = 0 }, "event_time_ns"},
		{"no payload", func(e *TelemetryEnvelope) { e.RawPayload = nil }, "raw_payload"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := valid
			tt.mutate(&e)
			err := e.Validate()
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want mention of %q", err, tt.want)
			}
		})
	}
}
