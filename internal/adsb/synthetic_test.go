package adsb

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestSyntheticDeterministic(t *testing.T) {
	cfg := SyntheticConfig{
		Seed:     42,
		Aircraft: 8,
		Tick:     time.Second,
	}
	a, err := NewSynthetic(cfg)
	if err != nil {
		t.Fatalf("NewSynthetic: %v", err)
	}
	b, err := NewSynthetic(cfg)
	if err != nil {
		t.Fatalf("NewSynthetic: %v", err)
	}

	start := time.Unix(1700000000, 0)
	for i := 0; i < 20; i++ {
		at := start.Add(time.Duration(i) * time.Second)
		gotA := a.Step(at)
		gotB := b.Step(at)
		if !reflect.DeepEqual(gotA, gotB) {
			t.Fatalf("step %d differs between identical seeds", i)
		}
		if len(gotA) != 8 {
			t.Fatalf("step %d produced %d envelopes", i, len(gotA))
		}
	}
}

func TestSyntheticGreatCircleMovement(t *testing.T) {
	s, err := NewSynthetic(SyntheticConfig{Seed: 7, Aircraft: 1, Tick: time.Second})
	if err != nil {
		t.Fatalf("NewSynthetic: %v", err)
	}
	state := s.states[0]
	state.lat, state.lon = 51.5, -0.1
	state.heading = 90
	state.speedKt = 360
	state.targetSpeedKt = 360
	state.altFt = 10000
	state.verticalRateFpm = 0
	state.onGround = false

	start := time.Unix(1700000000, 0)
	s.Step(start)
	lat1, lon1 := state.lat, state.lon

	s.Step(start.Add(time.Hour))
	lat2, lon2 := state.lat, state.lon

	got := haversineNM(lat1, lon1, lat2, lon2)
	if math.Abs(got-360) > 18 {
		t.Errorf("moved %.1f nm in 1h at 360kt, want ~360", got)
	}
}

func TestSyntheticGroundTransition(t *testing.T) {
	s, err := NewSynthetic(SyntheticConfig{
		Seed:                 11,
		Aircraft:             1,
		Tick:                 time.Second,
		GroundTransitionProb: 1.0,
	})
	if err != nil {
		t.Fatalf("NewSynthetic: %v", err)
	}
	state := s.states[0]
	state.onGround = false
	state.altFt = 1000
	state.verticalRateFpm = 0
	state.speedKt = 180

	envs := s.Step(time.Unix(1700000000, 0))
	if !state.onGround {
		t.Fatal("aircraft did not transition to ground")
	}
	if len(envs) != 1 || !strings.Contains(string(envs[0].RawPayload), `"alt_baro":"ground"`) {
		t.Errorf("payload = %s, want alt_baro ground", envs[0].RawPayload)
	}
}

func TestSyntheticValidation(t *testing.T) {
	if _, err := NewSynthetic(SyntheticConfig{GroundTransitionProb: 1.5}); err == nil {
		t.Error("expected probability validation error")
	}
	if _, err := NewSynthetic(SyntheticConfig{Regions: []Region{{Name: "x", Lat: 95, RadiusNM: 10}}}); err == nil {
		t.Error("expected region validation error")
	}
}

func haversineNM(lat1, lon1, lat2, lon2 float64) float64 {
	const r = 3440.065
	phi1 := lat1 * math.Pi / 180
	phi2 := lat2 * math.Pi / 180
	dPhi := (lat2 - lat1) * math.Pi / 180
	dLambda := (lon2 - lon1) * math.Pi / 180
	a := math.Sin(dPhi/2)*math.Sin(dPhi/2) +
		math.Cos(phi1)*math.Cos(phi2)*math.Sin(dLambda/2)*math.Sin(dLambda/2)
	return 2 * r * math.Asin(math.Min(1, math.Sqrt(a)))
}
