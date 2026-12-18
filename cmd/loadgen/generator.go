package main

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"time"

	"skystream/internal/adsb"
	"skystream/internal/model"
)

// eventKind classifies generated traffic so tests and stats can separate
// healthy, schema-drifted, and corrupt records.
type eventKind int

const (
	kindValid eventKind = iota
	kindDrift
	kindCorrupt
)

// generator produces deterministic raw ADS-B objects for a fixed seed.
type generator struct {
	rng         *rand.Rand
	seq         uint64
	driftRate   float64
	corruptRate float64
}

func newGenerator(seed int64, driftRate, corruptRate float64) *generator {
	return &generator{
		rng:         rand.New(rand.NewSource(seed)),
		driftRate:   driftRate,
		corruptRate: corruptRate,
	}
}

// Next returns one enveloped event. Content is a pure function of the seed,
// call order, and timestamp.
func (g *generator) Next(at time.Time) (adsb.TelemetryEnvelope, eventKind) {
	g.seq++
	icao24 := fmt.Sprintf("%06x", g.rng.Intn(0x1000000))
	obj := map[string]any{
		"hex":      icao24,
		"flight":   fmt.Sprintf("SKY%04d", g.rng.Intn(10000)),
		"lat":      round(35+g.rng.Float64()*25, 6),
		"lon":      round(-100+g.rng.Float64()*60, 6),
		"alt_baro": 1000 + g.rng.Intn(38000),
		"gs":       round(180+g.rng.Float64()*320, 1),
		"track":    round(g.rng.Float64()*360, 1),
		"seen_pos": 0.0,
		"now":      float64(at.UnixNano()) / float64(time.Second),
	}

	kind := kindValid
	roll := g.rng.Float64()
	switch {
	case roll < g.corruptRate:
		kind = kindCorrupt
	case roll < g.corruptRate+g.driftRate:
		kind = kindDrift
	}

	if kind == kindDrift {
		g.applyDrift(obj)
	}

	raw, err := json.Marshal(obj)
	if err != nil {
		// All values are JSON-safe primitives.
		raw = []byte(`{}`)
	}
	if kind == kindCorrupt && len(raw) > 3 {
		raw = raw[:len(raw)-3]
	}

	return adsb.TelemetryEnvelope{
		EventID:      model.DeterministicEventID("", icao24, at, raw),
		ICAO24:       icao24,
		Source:       "loadgen",
		IngestedAtNS: at.UnixNano(),
		EventTimeNS:  at.UnixNano(),
		RawPayload:   raw,
	}, kind
}

func (g *generator) applyDrift(obj map[string]any) {
	switch g.rng.Intn(4) {
	case 0:
		obj["unexpected_field"] = map[string]any{"value": g.rng.Intn(1000)}
	case 1:
		obj["alt_baro"] = fmt.Sprintf("%d", 1000+g.rng.Intn(38000))
	case 2:
		delete(obj, "lat")
	case 3:
		obj["lat"] = nil
		obj["lon"] = nil
	}
}

func round(v float64, places int) float64 {
	scale := math.Pow(10, float64(places))
	return math.Round(v*scale) / scale
}
