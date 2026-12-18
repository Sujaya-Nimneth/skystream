package schema

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"skystream/internal/model"
)

func testNormalizer(t *testing.T, strict bool) *Normalizer {
	t.Helper()
	c, err := DefaultContract()
	if err != nil {
		t.Fatalf("DefaultContract: %v", err)
	}
	return NewNormalizer(c, strict)
}

const normalizerPayload = `{"hex":"a1b2c3","flight":"SKW123 ","alt_baro":35000,"gs":450.5,"lat":51.1,"lon":-0.2,"track":270.5,"baro_rate":-63.6,"squawk":"7421","seen_pos":1.25,"now":1700000000.5,"extra":{"nested":[1,2,3]}}`

func TestNormalizeFullEvent(t *testing.T) {
	n := testNormalizer(t, true)
	ingestedAt := time.Unix(1700000100, 0)
	event, err := n.Normalize([]byte(normalizerPayload), ingestedAt)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}

	if event.ICAO24 != "a1b2c3" || event.Callsign == nil || *event.Callsign != "SKW123" {
		t.Errorf("identity = %q/%v", event.ICAO24, event.Callsign)
	}
	if event.AltBaroFt == nil || *event.AltBaroFt != 35000 {
		t.Errorf("alt = %v", event.AltBaroFt)
	}
	if event.OnGround != nil {
		t.Errorf("on_ground = %v, want nil for a numeric altitude", event.OnGround)
	}
	if event.VerticalRateFpm == nil || *event.VerticalRateFpm != -64 {
		t.Errorf("vertical rate = %v", event.VerticalRateFpm)
	}
	if event.IngestedAtNS != ingestedAt.UnixNano() {
		t.Errorf("ingested_at_ns = %d", event.IngestedAtNS)
	}
	wantTime := time.Unix(0, int64(1700000000.5*float64(time.Second)))
	if event.EventTime.UnixNano() != wantTime.UnixNano() {
		t.Errorf("event time = %v, want %v", event.EventTime, wantTime)
	}
	if want := model.DeterministicEventID("", "a1b2c3", wantTime, []byte(normalizerPayload)); event.EventID != want {
		t.Errorf("event id = %q, want %q", event.EventID, want)
	}
	if string(event.RawJSON) != normalizerPayload {
		t.Errorf("raw json changed")
	}
	if err := event.Validate(); err != nil {
		t.Errorf("normalized event invalid: %v", err)
	}
}

func TestNormalizeGroundAltitude(t *testing.T) {
	n := testNormalizer(t, true)
	event, err := n.Normalize([]byte(`{"hex":"a1b2c3","alt_baro":"ground"}`), time.Unix(1700000100, 0))
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if event.OnGround == nil || !*event.OnGround {
		t.Fatalf("on_ground = %v, want true", event.OnGround)
	}
	if event.AltBaroFt == nil || *event.AltBaroFt != 0 {
		t.Errorf("alt = %v, want 0", event.AltBaroFt)
	}
}

func TestNormalizeOptionalFields(t *testing.T) {
	n := testNormalizer(t, true)
	event, err := n.Normalize([]byte(`{"hex":"a1b2c3","lat":51.1}`), time.Unix(1700000100, 0))
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if event.Callsign != nil || event.AltBaroFt != nil || event.Squawk != nil {
		t.Errorf("optional fields = %+v", event)
	}
	if event.EventTime.UnixNano() != time.Unix(1700000100, 0).UnixNano() {
		t.Errorf("event time should fall back to ingest time, got %v", event.EventTime)
	}
}

func TestNormalizeUnknownAltString(t *testing.T) {
	raw := []byte(`{"hex":"a1b2c3","alt_baro":"airborne"}`)

	strict := testNormalizer(t, true)
	_, err := strict.Normalize(raw, time.Unix(1700000100, 0))
	if !errors.Is(err, ErrUnexpectedType) {
		t.Fatalf("strict error = %v, want ErrUnexpectedType", err)
	}
	var parseErr *ParseError
	if !errors.As(err, &parseErr) || parseErr.Field != "alt_baro" {
		t.Errorf("parse error = %+v", parseErr)
	}

	lenient := testNormalizer(t, false)
	event, err := lenient.Normalize(raw, time.Unix(1700000100, 0))
	if err != nil {
		t.Fatalf("lenient Normalize: %v", err)
	}
	if event.AltBaroFt != nil || event.OnGround != nil {
		t.Errorf("unknown string should be ignored, got alt=%v ground=%v", event.AltBaroFt, event.OnGround)
	}
}

func TestNormalizeErrors(t *testing.T) {
	at := time.Unix(1700000100, 0)
	tests := []struct {
		name  string
		raw   string
		want  error
		field string
	}{
		{"truncated", `{"hex":"a1b2c3"`, ErrMalformedJSON, ""},
		{"empty", ``, ErrMalformedJSON, ""},
		{"missing hex", `{"lat":51.1}`, ErrMissingKey, "hex"},
		{"null hex", `{"hex":null}`, ErrMissingKey, "hex"},
		{"invalid hex", `{"hex":"zzzzzz"}`, ErrInvalidValue, "hex"},
		{"lat high", `{"hex":"a1b2c3","lat":91}`, ErrOutOfBounds, "lat"},
		{"lat low", `{"hex":"a1b2c3","lat":-91}`, ErrOutOfBounds, "lat"},
		{"lon high", `{"hex":"a1b2c3","lon":181}`, ErrOutOfBounds, "lon"},
		{"gs negative", `{"hex":"a1b2c3","gs":-1}`, ErrOutOfBounds, "gs"},
		{"alt high", `{"hex":"a1b2c3","alt_baro":70000}`, ErrOutOfBounds, "alt_baro"},
		{"rate high", `{"hex":"a1b2c3","baro_rate":25000}`, ErrOutOfBounds, "baro_rate"},
		{"lat type", `{"hex":"a1b2c3","lat":"51.1"}`, ErrUnexpectedType, "lat"},
		{"alt type", `{"hex":"a1b2c3","alt_baro":true}`, ErrUnexpectedType, "alt_baro"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := testNormalizer(t, true)
			_, err := n.Normalize([]byte(tt.raw), at)
			if !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want %v", err, tt.want)
			}
			if tt.field != "" {
				var parseErr *ParseError
				if !errors.As(err, &parseErr) || parseErr.Field != tt.field {
					t.Errorf("field = %q, want %q", parseErr.Field, tt.field)
				}
			}
		})
	}
}

func TestNormalizeIgnoresUnknownNestedFields(t *testing.T) {
	n := testNormalizer(t, true)
	raw := `{"hex":"a1b2c3","deep":{"a":{"b":{"c":[1,{"d":2}]}}}}`
	event, err := n.Normalize([]byte(raw), time.Unix(1700000100, 0))
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if !json.Valid(event.RawJSON) {
		t.Errorf("raw json invalid")
	}
}
