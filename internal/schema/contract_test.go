package schema

import (
	"errors"
	"strings"
	"testing"
)

func TestDefaultContract(t *testing.T) {
	c, err := DefaultContract()
	if err != nil {
		t.Fatalf("DefaultContract: %v", err)
	}
	if c.Version != "adsb_v2" {
		t.Errorf("version = %q", c.Version)
	}
	if len(c.Fields) < 40 {
		t.Errorf("fields = %d, want a broad ADS-B v2 set", len(c.Fields))
	}
	hex, ok := c.Fields["hex"]
	if !ok || !hex.Required || !hex.allows(TypeString) {
		t.Errorf("hex contract = %+v", hex)
	}
	alt := c.Fields["alt_baro"]
	if !alt.allows(TypeNumber) || !alt.allows(TypeString) || !contains(alt.Enum[TypeString], "ground") || contains(alt.Enum[TypeString], "airborne") {
		t.Errorf("alt_baro union = %+v", alt)
	}
	lat, ok := c.Bounds["lat"]
	if !ok || lat.Min == nil || *lat.Min != -90 || lat.Max == nil || *lat.Max != 90 {
		t.Errorf("lat bounds = %+v", lat)
	}
	if c.NullSpike.Window != 1000 || c.NullSpike.Threshold != 0.25 {
		t.Errorf("null spike = %+v", c.NullSpike)
	}
}

func TestLoadContractRejectsBadDocuments(t *testing.T) {
	tests := []struct {
		name string
		doc  string
		want string
	}{
		{"malformed", `{`, "decode contract"},
		{"no version", `{"fields":{"hex":{"types":["string"],"required":true}},"null_spike":{"fields":["hex"],"threshold":0.2,"window":10}}`, "version"},
		{"no fields", `{"version":"v","null_spike":{"fields":["hex"],"threshold":0.2,"window":10}}`, "at least one field"},
		{"unknown type", `{"version":"v","fields":{"hex":{"types":["integer"],"required":true}},"null_spike":{"fields":["hex"],"threshold":0.2,"window":10}}`, "unknown type"},
		{"no required", `{"version":"v","fields":{"hex":{"types":["string"]}},"null_spike":{"fields":["hex"],"threshold":0.2,"window":10}}`, "required"},
		{"enum not allowed", `{"version":"v","fields":{"hex":{"types":["string"],"required":true,"enum":{"number":["1"]}}},"null_spike":{"fields":["hex"],"threshold":0.2,"window":10}}`, "not allowed"},
		{"bound unknown field", `{"version":"v","fields":{"hex":{"types":["string"],"required":true}},"bounds":{"lat":{"min":-90}},"null_spike":{"fields":["hex"],"threshold":0.2,"window":10}}`, "unknown field"},
		{"bound inverted", `{"version":"v","fields":{"hex":{"types":["number"],"required":true}},"bounds":{"hex":{"min":10,"max":1}},"null_spike":{"fields":["hex"],"threshold":0.2,"window":10}}`, "min > max"},
		{"bad threshold", `{"version":"v","fields":{"hex":{"types":["string"],"required":true}},"null_spike":{"fields":["hex"],"threshold":0,"window":10}}`, "threshold"},
		{"bad window", `{"version":"v","fields":{"hex":{"types":["string"],"required":true}},"null_spike":{"fields":["hex"],"threshold":0.2,"window":0}}`, "window"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := LoadContract([]byte(tt.doc))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want mention of %q", err, tt.want)
			}
		})
	}
}

func TestParseErrorFormatting(t *testing.T) {
	err := &ParseError{Kind: ErrOutOfBounds, Field: "lat", Value: "91", Detail: "above maximum 90"}
	if !strings.Contains(err.Error(), "lat") || !strings.Contains(err.Error(), "91") {
		t.Errorf("error = %q", err)
	}
	if !errors.Is(err, ErrOutOfBounds) {
		t.Error("ParseError should unwrap to its kind")
	}
}
