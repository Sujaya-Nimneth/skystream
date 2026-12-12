package schema

import (
	"errors"
	"testing"

	"skystream/internal/model"
)

func TestScannerAcceptsValidJSON(t *testing.T) {
	payloads := []string{
		`{}`,
		`{"hex":"a1b2c3"}`,
		`{"hex":"a1b2c3","flight":"A\"B","n":1e10,"x":-0.5e-3,"b":true,"z":null}`,
		`{"hex":"a1b2c3","a":[1,{"k":"v"},[true,false,null]],"o":{}}`,
		`{"hex":"a1b2c3","unicode":"ABé"}`,
	}
	for _, payload := range payloads {
		d := testDetector(t, DetectorOptions{})
		if _, err := d.Inspect([]byte(payload)); err != nil {
			t.Errorf("payload %s rejected: %v", payload, err)
		}
	}
}

func TestScannerRejectsInvalidJSON(t *testing.T) {
	payloads := []string{
		`{"hex":"a1b2c3","n":1.}`,
		`{"hex":"a1b2c3","n":01}`,
		`{"hex":"a1b2c3","n":-}`,
		`{"hex":"a1b2c3","s":"\q"}`,
		`{"hex":"a1b2c3","s":"a`,
		`{"hex":"a1b2c3","t":tru}`,
		`{"hex":"a1b2c3",}`,
		`{"hex":"a1b2c3"`,
		`{"hex":"a1b2c3","s":"line` + "\n" + `break"}`,
	}
	for _, payload := range payloads {
		d := testDetector(t, DetectorOptions{})
		_, err := d.Inspect([]byte(payload))
		if !errors.Is(err, ErrMalformedJSON) {
			t.Errorf("payload %q error = %v, want ErrMalformedJSON", payload, err)
		}
	}
}

func TestScannerEmptyObjectMissingRequired(t *testing.T) {
	d := testDetector(t, DetectorOptions{})
	drifts, err := d.Inspect([]byte(`{}`))
	if err != nil {
		t.Fatalf("Inspect: %v", err)
	}
	if len(drifts) != 1 || drifts[0].Kind != model.DriftMissingRequired || drifts[0].FieldPath != "hex" {
		t.Fatalf("drifts = %+v", drifts)
	}
}
