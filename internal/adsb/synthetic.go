package adsb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand"
	"time"

	"skystream/internal/model"
)

// SyntheticConfig controls the offline generator. Zero values select defaults.
type SyntheticConfig struct {
	Seed                 int64
	Aircraft             int
	Tick                 time.Duration
	Regions              []Region
	GroundTransitionProb float64
	Now                  func() time.Time
	Logger               *slog.Logger
}

// Synthetic produces deterministic, physically plausible aircraft states for
// offline runs.
type Synthetic struct {
	states []*aircraftState
	rng    *rand.Rand
	cfg    SyntheticConfig
	last   time.Time
}

type aircraftState struct {
	icao24          string
	callsign        string
	lat             float64
	lon             float64
	heading         float64
	speedKt         float64
	altFt           float64
	verticalRateFpm float64
	targetSpeedKt   float64
	onGround        bool
	groundTicks     int
}

var callsignPrefixes = []string{"SKW", "BAW", "DLH", "EZY", "AFR", "UAL", "DAL", "SWR"}

// NewSynthetic builds a deterministic generator.
func NewSynthetic(cfg SyntheticConfig) (*Synthetic, error) {
	if cfg.Aircraft <= 0 {
		cfg.Aircraft = 50
	}
	if cfg.Tick <= 0 {
		cfg.Tick = time.Second
	}
	if len(cfg.Regions) == 0 {
		cfg.Regions = DefaultRegions
	}
	for _, r := range cfg.Regions {
		if err := validateRegion(r); err != nil {
			return nil, fmt.Errorf("synthetic: region %q: %w", r.Name, err)
		}
	}
	if cfg.GroundTransitionProb < 0 || cfg.GroundTransitionProb > 1 {
		return nil, errors.New("synthetic: ground_transition_prob must be within [0, 1]")
	}
	if cfg.GroundTransitionProb == 0 {
		cfg.GroundTransitionProb = 0.02
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	s := &Synthetic{rng: rand.New(rand.NewSource(cfg.Seed)), cfg: cfg}
	s.states = make([]*aircraftState, 0, cfg.Aircraft)
	for i := 0; i < cfg.Aircraft; i++ {
		s.states = append(s.states, s.newAircraft(i))
	}
	return s, nil
}

func (s *Synthetic) newAircraft(index int) *aircraftState {
	hub := s.cfg.Regions[index%len(s.cfg.Regions)]
	a := &aircraftState{
		icao24:          fmt.Sprintf("%06x", s.rng.Intn(0x1000000)),
		callsign:        fmt.Sprintf("%s%d", callsignPrefixes[s.rng.Intn(len(callsignPrefixes))], 100+s.rng.Intn(8900)),
		lat:             clampLat(hub.Lat + (s.rng.Float64()*2-1)*1.5),
		lon:             wrapLon(hub.Lon + (s.rng.Float64()*2-1)*1.5),
		heading:         s.rng.Float64() * 360,
		speedKt:         220 + s.rng.Float64()*240,
		altFt:           math.Round((1000+s.rng.Float64()*38000)/100) * 100,
		verticalRateFpm: s.rng.Float64()*2400 - 1200,
	}
	a.targetSpeedKt = a.speedKt
	if s.rng.Float64() < 0.1 {
		a.onGround = true
		a.altFt = 0
		a.speedKt = 5 + s.rng.Float64()*20
		a.verticalRateFpm = 0
		a.groundTicks = 10 + s.rng.Intn(60)
	}
	return a
}

// Run emits one envelope per aircraft per tick until ctx is canceled.
func (s *Synthetic) Run(ctx context.Context, out chan<- TelemetryEnvelope) error {
	ticker := time.NewTicker(s.cfg.Tick)
	defer ticker.Stop()

	for {
		envs := s.Step(s.cfg.Now())
		if err := sendAll(ctx, out, envs); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Step advances the simulation to at and returns the current envelopes.
func (s *Synthetic) Step(at time.Time) []TelemetryEnvelope {
	dt := s.cfg.Tick.Seconds()
	if !s.last.IsZero() {
		if elapsed := at.Sub(s.last).Seconds(); elapsed > 0 {
			dt = elapsed
		}
	}
	s.last = at

	envs := make([]TelemetryEnvelope, 0, len(s.states))
	for _, a := range s.states {
		s.stepState(a, dt)
		raw, err := json.Marshal(a.payload(at))
		if err != nil {
			// All payload values are JSON-safe primitives.
			continue
		}
		envs = append(envs, TelemetryEnvelope{
			EventID:      model.DeterministicEventID("", a.icao24, at, raw),
			ICAO24:       a.icao24,
			Source:       "synthetic",
			IngestedAtNS: at.UnixNano(),
			EventTimeNS:  at.UnixNano(),
			RawPayload:   raw,
		})
	}
	return envs
}

func (s *Synthetic) stepState(a *aircraftState, dtSec float64) {
	if a.onGround {
		a.speedKt = 5 + s.rng.Float64()*25
		a.altFt = 0
		a.verticalRateFpm = 0
		a.heading = wrapHeading(a.heading + s.rng.Float64()*4 - 2)
		a.groundTicks--
		if a.groundTicks <= 0 {
			a.onGround = false
			a.altFt = 500
			a.speedKt = 160
			a.verticalRateFpm = 1800
			a.targetSpeedKt = 240 + s.rng.Float64()*120
		}
		s.move(a, dtSec)
		return
	}

	if s.rng.Float64() < 0.03 {
		if s.rng.Float64() < 0.5 {
			a.verticalRateFpm = -(200 + s.rng.Float64()*1800)
		} else {
			a.verticalRateFpm = 200 + s.rng.Float64()*1800
		}
	}
	a.altFt += a.verticalRateFpm * dtSec / 60
	if a.altFt < 500 {
		a.altFt = 500
		if a.verticalRateFpm < 0 {
			a.verticalRateFpm = 0
		}
	}
	if a.altFt > 41000 {
		a.altFt = 41000
		if a.verticalRateFpm > 0 {
			a.verticalRateFpm = 0
		}
	}

	if s.rng.Float64() < 0.01 {
		a.targetSpeedKt = 240 + s.rng.Float64()*220
	}
	a.speedKt += (a.targetSpeedKt - a.speedKt) * 0.05
	a.heading = wrapHeading(a.heading + s.rng.Float64()*3 - 1.5)

	if a.altFt < 2000 && s.rng.Float64() < s.cfg.GroundTransitionProb {
		a.onGround = true
		a.altFt = 0
		a.speedKt = 15
		a.verticalRateFpm = 0
		a.groundTicks = 20 + s.rng.Intn(60)
	}
	s.move(a, dtSec)
}

func (s *Synthetic) move(a *aircraftState, dtSec float64) {
	distanceNM := a.speedKt * dtSec / 3600
	a.lat, a.lon = destinationPoint(a.lat, a.lon, a.heading, distanceNM)
}

func (a *aircraftState) payload(at time.Time) map[string]any {
	out := map[string]any{
		"hex":      a.icao24,
		"flight":   a.callsign,
		"lat":      round(a.lat, 6),
		"lon":      round(a.lon, 6),
		"gs":       round(a.speedKt, 1),
		"track":    round(a.heading, 1),
		"seen_pos": 0.0,
		"now":      float64(at.UnixNano()) / float64(time.Second),
	}
	if a.onGround {
		out["alt_baro"] = "ground"
	} else {
		out["alt_baro"] = int(math.Round(a.altFt))
		out["baro_rate"] = int(math.Round(a.verticalRateFpm))
	}
	return out
}

const earthRadiusNM = 3440.065

// destinationPoint moves distanceNM along bearingDeg from lat/lon on a sphere.
func destinationPoint(lat, lon, bearingDeg, distanceNM float64) (float64, float64) {
	delta := distanceNM / earthRadiusNM
	theta := bearingDeg * math.Pi / 180
	phi1 := lat * math.Pi / 180
	lambda1 := lon * math.Pi / 180

	sinPhi2 := math.Sin(phi1)*math.Cos(delta) + math.Cos(phi1)*math.Sin(delta)*math.Cos(theta)
	phi2 := math.Asin(sinPhi2)
	lambda2 := lambda1 + math.Atan2(
		math.Sin(theta)*math.Sin(delta)*math.Cos(phi1),
		math.Cos(delta)-math.Sin(phi1)*sinPhi2,
	)
	return clampLat(phi2 * 180 / math.Pi), wrapLon(lambda2 * 180 / math.Pi)
}

func clampLat(lat float64) float64 {
	return math.Max(-89.9, math.Min(89.9, lat))
}

func wrapLon(lon float64) float64 {
	for lon > 180 {
		lon -= 360
	}
	for lon < -180 {
		lon += 360
	}
	return lon
}

func wrapHeading(h float64) float64 {
	for h < 0 {
		h += 360
	}
	for h >= 360 {
		h -= 360
	}
	return h
}

func round(v float64, places int) float64 {
	scale := math.Pow(10, float64(places))
	return math.Round(v*scale) / scale
}
