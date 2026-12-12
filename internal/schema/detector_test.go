package schema

import (
	"errors"
	"strings"
	"testing"

	"skystream/internal/model"
)

const validPayload = `{"hex":"a1b2c3","flight":"SKW123 ","alt_baro":35000,"gs":450.5,"lat":51.1,"lon":-0.2,"track":270.5,"baro_rate":-64,"squawk":"7421","seen_pos":1.25,"now":1700000000.5,"mlat":[],"nav_modes":["autopilot"],"category":"A3"}`

func testDetector(t *testing.T, opts DetectorOptions) *Detector {
	t.Helper()
	c, err := DefaultContract()
	if err != nil {
		t.Fatalf("DefaultContract: %v", err)
	}
	d, err := NewDetector(c, opts)
	if err != nil {
		t.Fatalf("NewDetector: %v", err)
	}
	return d
}

func TestDetectorConformingPayload(t *testing.T) {
	d := testDetector(t, DetectorOptions{})
	drifts, err := d.Inspect([]byte(validPayload))
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if len(drifts) != 0 {
		t.Fatalf("drifts = %+v, want none", drifts)
	}
}

func TestDetectorDriftKinds(t *testing.T) {
	tests := []struct {
		name      string
		payload   string
		wantKind  model.DriftKind
		wantField string
	}{
		{
			name:      "new field",
			payload:   `{"hex":"a1b2c3","brand_new":42}`,
			wantKind:  model.DriftNewField,
			wantField: "brand_new",
		},
		{
			name:      "type mismatch string for number",
			payload:   `{"hex":"a1b2c3","lat":"51.1"}`,
			wantKind:  model.DriftTypeMismatch,
			wantField: "lat",
		},
		{
			name:      "type mismatch object for scalar",
			payload:   `{"hex":"a1b2c3","alt_baro":{"value":1}}`,
			wantKind:  model.DriftTypeMismatch,
			wantField: "alt_baro",
		},
		{
			name:      "type mismatch array for scalar",
			payload:   `{"hex":"a1b2c3","gs":[]}`,
			wantKind:  model.DriftTypeMismatch,
			wantField: "gs",
		},
		{
			name:      "unknown alt string",
			payload:   `{"hex":"a1b2c3","alt_baro":"airborne"}`,
			wantKind:  model.DriftTypeMismatch,
			wantField: "alt_baro",
		},
		{
			name:      "missing required field",
			payload:   `{"lat":51.1}`,
			wantKind:  model.DriftMissingRequired,
			wantField: "hex",
		},
		{
			name:      "null required field",
			payload:   `{"hex":null}`,
			wantKind:  model.DriftMissingRequired,
			wantField: "hex",
		},
		{
			name:      "deeply nested unknown field",
			payload:   `{"hex":"a1b2c3","meta":{"a":{"b":{"c":[1,2,3]}}}}`,
			wantKind:  model.DriftNewField,
			wantField: "meta",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := testDetector(t, DetectorOptions{})
			drifts, err := d.Inspect([]byte(tt.payload))
			if err != nil {
				t.Fatalf("Inspect: %v", err)
			}
			if len(drifts) != 1 {
				t.Fatalf("drifts = %+v, want exactly 1", drifts)
			}
			if drifts[0].Kind != tt.wantKind || drifts[0].FieldPath != tt.wantField {
				t.Errorf("drift = %+v, want %s/%s", drifts[0], tt.wantKind, tt.wantField)
			}
		})
	}
}

func TestDetectorAllowsGroundUnion(t *testing.T) {
	d := testDetector(t, DetectorOptions{})
	drifts, err := d.Inspect([]byte(`{"hex":"a1b2c3","alt_baro":"ground"}`))
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if len(drifts) != 0 {
		t.Fatalf("drifts = %+v, want none", drifts)
	}
}

func TestDetectorNullSpike(t *testing.T) {
	payload := func(latNull bool) []byte {
		if latNull {
			return []byte(`{"hex":"a1b2c3","lat":null,"lon":0,"alt_baro":1000,"gs":100}`)
		}
		return []byte(`{"hex":"a1b2c3","lat":51.1,"lon":0,"alt_baro":1000,"gs":100}`)
	}

	countNullSpikes := func(d *Detector, nulls, total int) int {
		t.Helper()
		spikes := 0
		for i := 0; i < total; i++ {
			drifts, err := d.Inspect(payload(i < nulls))
			if err != nil {
				t.Fatalf("Inspect %d: %v", i, err)
			}
			for _, drift := range drifts {
				if drift.Kind == model.DriftNullSpike {
					if drift.FieldPath != "lat" {
						t.Fatalf("unexpected null spike field %q", drift.FieldPath)
					}
					spikes++
				}
			}
		}
		return spikes
	}

	t.Run("above threshold alerts once", func(t *testing.T) {
		d := testDetector(t, DetectorOptions{})
		if got := countNullSpikes(d, 300, 1000); got != 1 {
			t.Errorf("spikes = %d, want 1", got)
		}
	})

	t.Run("below threshold stays quiet", func(t *testing.T) {
		d := testDetector(t, DetectorOptions{})
		if got := countNullSpikes(d, 200, 1000); got != 0 {
			t.Errorf("spikes = %d, want 0", got)
		}
	})

	t.Run("re-arms after rate recovers", func(t *testing.T) {
		d := testDetector(t, DetectorOptions{NullWindow: 10, NullThreshold: 0.5})
		if got := countNullSpikes(d, 5, 10); got != 1 {
			t.Fatalf("first spike = %d, want 1", got)
		}
		if got := countNullSpikes(d, 0, 10); got != 0 {
			t.Fatalf("spike during recovery = %d, want 0", got)
		}
		if got := countNullSpikes(d, 6, 10); got != 1 {
			t.Errorf("second spike = %d, want 1", got)
		}
	})
}

func TestDetectorMalformedInput(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		want    error
	}{
		{"truncated", `{"hex":`, ErrMalformedJSON},
		{"trailing garbage", `{"hex":"a1b2c3"} nope`, ErrMalformedJSON},
		{"trailing object", `{"hex":"a1b2c3"} {}`, ErrMalformedJSON},
		{"top level array", `[1,2,3]`, ErrUnexpectedType},
		{"top level string", `"nope"`, ErrUnexpectedType},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := testDetector(t, DetectorOptions{})
			_, err := d.Inspect([]byte(tt.payload))
			if !errors.Is(err, tt.want) {
				t.Errorf("error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestDetectorNestingLimit(t *testing.T) {
	d := testDetector(t, DetectorOptions{})
	payload := `{"hex":"a1b2c3","meta":` + strings.Repeat("[", 100) + strings.Repeat("]", 100) + `}`
	_, err := d.Inspect([]byte(payload))
	if !errors.Is(err, ErrMalformedJSON) {
		t.Errorf("error = %v, want nesting failure", err)
	}
}

func TestNewDetectorValidation(t *testing.T) {
	c, err := DefaultContract()
	if err != nil {
		t.Fatalf("DefaultContract: %v", err)
	}
	if _, err := NewDetector(nil, DetectorOptions{}); err == nil {
		t.Error("expected nil contract error")
	}
	if _, err := NewDetector(c, DetectorOptions{WatchedFields: []string{"nope"}}); err == nil {
		t.Error("expected unknown watched field error")
	}
	if _, err := NewDetector(c, DetectorOptions{NullThreshold: 2}); err == nil {
		t.Error("expected threshold error")
	}
}

func TestDetectorConformingPayloadAllocatesNothing(t *testing.T) {
	d := testDetector(t, DetectorOptions{})
	raw := []byte(validPayload)
	allocs := testing.AllocsPerRun(1000, func() {
		if _, err := d.Inspect(raw); err != nil {
			t.Fatalf("Inspect: %v", err)
		}
	})
	if allocs != 0 {
		t.Errorf("conforming inspection allocates %.2f objects per message, want 0", allocs)
	}
}
