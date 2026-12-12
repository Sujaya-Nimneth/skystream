package model

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func ptr[T any](v T) *T { return &v }

func sampleEvent() TelemetryEvent {
	return TelemetryEvent{
		EventID:         DeterministicEventID("test", "a1b2c3", time.Unix(1700000000, 0), []byte(`{"hex":"a1b2c3"}`)),
		ICAO24:          "a1b2c3",
		Callsign:        ptr("SKW123"),
		Lat:             ptr(37.6188),
		Lon:             ptr(-122.3755),
		AltBaroFt:       ptr(int32(35000)),
		OnGround:        ptr(false),
		GroundSpeedKt:   ptr(452.5),
		TrackDeg:        ptr(271.0),
		VerticalRateFpm: ptr(int32(-64)),
		Squawk:          ptr("7421"),
		RawJSON:         json.RawMessage(`{"hex":"a1b2c3","alt_baro":35000}`),
		EventTime:       time.Unix(1700000000, 0).UTC(),
		IngestedAtNS:    1700000000123456789,
	}
}

func TestTelemetryEventJSONRoundTrip(t *testing.T) {
	in := sampleEvent()
	blob, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out TelemetryEvent
	if err := json.Unmarshal(blob, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out.EventID != in.EventID || out.ICAO24 != in.ICAO24 || *out.Callsign != *in.Callsign {
		t.Errorf("identity fields changed: %+v", out)
	}
	if out.EventTime.Unix() != in.EventTime.Unix() {
		t.Errorf("event time = %v, want %v", out.EventTime, in.EventTime)
	}
	if string(out.RawJSON) != string(in.RawJSON) {
		t.Errorf("raw json = %s, want %s", out.RawJSON, in.RawJSON)
	}
}

func TestTelemetryEventOmitEmpty(t *testing.T) {
	blob, err := json.Marshal(TelemetryEvent{ICAO24: "a1b2c3"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, field := range []string{"callsign", "lat", "lon", "alt_baro_ft", "squawk"} {
		if strings.Contains(string(blob), `"`+field+`"`) {
			t.Errorf("expected %s to be omitted, got %s", field, blob)
		}
	}
}

func TestMarkPersisted(t *testing.T) {
	e := sampleEvent()
	persisted := time.Unix(0, e.IngestedAtNS+int64(12*time.Millisecond))
	e.MarkPersisted(persisted)
	if e.PersistedAtNS != persisted.UnixNano() {
		t.Errorf("persisted_at_ns = %d", e.PersistedAtNS)
	}
	if e.E2ELatencyMS != 12 {
		t.Errorf("e2e latency = %v, want 12", e.E2ELatencyMS)
	}
}

func TestValidate(t *testing.T) {
	if err := sampleEvent().Validate(); err != nil {
		t.Fatalf("sample event invalid: %v", err)
	}

	tests := []struct {
		name   string
		mutate func(*TelemetryEvent)
		want   string
	}{
		{"bad icao", func(e *TelemetryEvent) { e.ICAO24 = "zzzzzz" }, "icao24"},
		{"short icao", func(e *TelemetryEvent) { e.ICAO24 = "abc" }, "icao24"},
		{"zero time", func(e *TelemetryEvent) { e.EventTime = time.Time{} }, "event_time"},
		{"zero ingest", func(e *TelemetryEvent) { e.IngestedAtNS = 0 }, "ingested_at_ns"},
		{"lat range", func(e *TelemetryEvent) { e.Lat = ptr(91.0) }, "lat"},
		{"lon range", func(e *TelemetryEvent) { e.Lon = ptr(-181.0) }, "lon"},
		{"bad raw json", func(e *TelemetryEvent) { e.RawJSON = json.RawMessage(`{`) }, "raw_json"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := sampleEvent()
			tt.mutate(&e)
			err := e.Validate()
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q does not mention %q", err, tt.want)
			}
		})
	}
}

func TestEnvelopeRoundTrip(t *testing.T) {
	event := sampleEvent()
	env, err := NewEnvelope("readsb:30005", time.Unix(0, event.IngestedAtNS), event)
	if err != nil {
		t.Fatalf("NewEnvelope: %v", err)
	}
	if err := env.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	blob, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded Envelope
	if err := json.Unmarshal(blob, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Source != "readsb:30005" || decoded.IngestedAtNS != event.IngestedAtNS {
		t.Errorf("envelope metadata = %q/%d", decoded.Source, decoded.IngestedAtNS)
	}

	var out TelemetryEvent
	if err := decoded.Decode(&out); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if out.EventID != event.EventID || *out.Squawk != *event.Squawk {
		t.Errorf("payload round trip changed fields: %+v", out)
	}
}

func TestEnvelopeValidate(t *testing.T) {
	tests := []struct {
		name string
		env  Envelope
		want string
	}{
		{"no source", Envelope{IngestedAtNS: 1, Payload: json.RawMessage(`{}`)}, "source"},
		{"no ingest", Envelope{Source: "s", Payload: json.RawMessage(`{}`)}, "ingested_at_ns"},
		{"bad payload", Envelope{Source: "s", IngestedAtNS: 1, Payload: json.RawMessage(`{`)}, "payload"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.env.Validate()
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want mention of %q", err, tt.want)
			}
		})
	}
}

func TestDeterministicEventID(t *testing.T) {
	at := time.Unix(1700000000, 123)
	raw := []byte(`{"hex":"a1b2c3"}`)

	first := DeterministicEventID("readsb", "A1B2C3", at, raw)
	if got := DeterministicEventID("readsb", "a1b2c3", at, raw); got != first {
		t.Errorf("ID is not case-insensitive on icao24: %s vs %s", first, got)
	}
	if len(first) != 32 {
		t.Errorf("ID length = %d, want 32", len(first))
	}

	cases := map[string]string{
		"different source":    DeterministicEventID("dump1090", "a1b2c3", at, raw),
		"different aircraft":  DeterministicEventID("readsb", "d4e5f6", at, raw),
		"different timestamp": DeterministicEventID("readsb", "a1b2c3", at.Add(time.Second), raw),
		"different payload":   DeterministicEventID("readsb", "a1b2c3", at, []byte(`{"hex":"a1b2c3","alt_baro":1}`)),
	}
	for name, got := range cases {
		if got == first {
			t.Errorf("%s produced the same ID", name)
		}
	}
}

func TestDriftKindValid(t *testing.T) {
	for _, k := range []DriftKind{DriftNewField, DriftTypeMismatch, DriftMissingRequired, DriftNullSpike} {
		if !k.Valid() {
			t.Errorf("%q should be valid", k)
		}
	}
	if DriftKind("unknown").Valid() {
		t.Error("unknown kind should be invalid")
	}
}

func TestSchemaDriftEventValidate(t *testing.T) {
	ok := SchemaDriftEvent{
		DriftTime:       time.Now(),
		FieldPath:       "messages[0].alt_baro",
		Kind:            DriftTypeMismatch,
		ExpectedType:    "number",
		ObservedType:    "string",
		SampleValue:     `"35000"`,
		OccurrenceCount: 3,
	}
	if err := ok.Validate(); err != nil {
		t.Fatalf("valid event rejected: %v", err)
	}
	ok.Kind = DriftKind("bogus")
	if err := ok.Validate(); err == nil {
		t.Fatal("expected invalid kind to be rejected")
	}
}

func TestTruncatePayload(t *testing.T) {
	small := []byte(`{"ok":true}`)
	payload, size, truncated := TruncatePayload(small)
	if truncated || payload != string(small) || size != uint32(len(small)) {
		t.Errorf("small payload = %q/%d/%v", payload, size, truncated)
	}

	large := make([]byte, MaxDLQPayloadBytes+100)
	for i := range large {
		large[i] = 'x'
	}
	payload, size, truncated = TruncatePayload(large)
	if !truncated || len(payload) != MaxDLQPayloadBytes || size != uint32(len(large)) {
		t.Errorf("large payload len=%d size=%d truncated=%v", len(payload), size, truncated)
	}
}
