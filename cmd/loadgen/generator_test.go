package main

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestGeneratorDeterministic(t *testing.T) {
	a := newGenerator(99, 0.01, 0.005)
	b := newGenerator(99, 0.01, 0.005)
	start := time.Unix(1700000000, 0)

	for i := 0; i < 500; i++ {
		at := start.Add(time.Duration(i) * time.Millisecond)
		envA, kindA := a.Next(at)
		envB, kindB := b.Next(at)
		if kindA != kindB || !reflect.DeepEqual(envA, envB) {
			t.Fatalf("event %d differs between identical seeds", i)
		}
	}
}

func TestGeneratorChaosRatios(t *testing.T) {
	const total = 100_000
	g := newGenerator(7, 0.1, 0.05)
	at := time.Unix(1700000000, 0)

	var drift, corrupt int
	for i := 0; i < total; i++ {
		env, kind := g.Next(at)
		if err := env.Validate(); err != nil {
			t.Fatalf("event %d invalid: %v", i, err)
		}
		switch kind {
		case kindDrift:
			drift++
		case kindCorrupt:
			corrupt++
		}
	}

	if got := float64(drift) / total; got < 0.095 || got > 0.105 {
		t.Errorf("drift ratio = %.4f, want ~0.10", got)
	}
	if got := float64(corrupt) / total; got < 0.045 || got > 0.055 {
		t.Errorf("corrupt ratio = %.4f, want ~0.05", got)
	}
}

func TestGeneratorCorruptPayloadIsInvalidJSON(t *testing.T) {
	g := newGenerator(3, 0, 1)
	at := time.Unix(1700000000, 0)
	for i := 0; i < 100; i++ {
		env, kind := g.Next(at)
		if kind != kindCorrupt {
			t.Fatalf("event %d kind = %v, want corrupt", i, kind)
		}
		if json.Valid(env.RawPayload) {
			t.Fatalf("event %d corrupt payload is valid JSON: %s", i, env.RawPayload)
		}
	}
}

func TestGeneratorDriftVariants(t *testing.T) {
	g := newGenerator(5, 1, 0)
	at := time.Unix(1700000000, 0)

	var sawExtra, sawTypeMismatch, sawMissing, sawNull bool
	for i := 0; i < 200; i++ {
		env, kind := g.Next(at)
		if kind != kindDrift {
			t.Fatalf("event %d kind = %v, want drift", i, kind)
		}
		var obj map[string]any
		if err := json.Unmarshal(env.RawPayload, &obj); err != nil {
			t.Fatalf("event %d drift payload is not valid JSON: %v", i, err)
		}
		if _, ok := obj["unexpected_field"]; ok {
			sawExtra = true
		}
		if _, ok := obj["alt_baro"].(string); ok {
			sawTypeMismatch = true
		}
		if _, ok := obj["lat"]; !ok {
			sawMissing = true
		} else if obj["lat"] == nil {
			sawNull = true
		}
	}

	if !sawExtra || !sawTypeMismatch || !sawMissing || !sawNull {
		t.Errorf("drift variants seen: extra=%v type=%v missing=%v null=%v",
			sawExtra, sawTypeMismatch, sawMissing, sawNull)
	}
}

func TestGeneratorValidPayload(t *testing.T) {
	g := newGenerator(1, 0, 0)
	env, kind := g.Next(time.Unix(1700000000, 0))
	if kind != kindValid {
		t.Fatalf("kind = %v", kind)
	}
	if !json.Valid(env.RawPayload) {
		t.Fatalf("payload invalid: %s", env.RawPayload)
	}
	if err := env.Validate(); err != nil {
		t.Fatalf("envelope invalid: %v", err)
	}
	if env.Source != "loadgen" {
		t.Errorf("source = %q", env.Source)
	}
}

func TestPacing(t *testing.T) {
	for _, rate := range []int{1, 101, 5000, 20000} {
		for _, workers := range []int{1, 4} {
			for ms := 0; ms <= 2000; ms += 10 {
				var total int64
				for id := 0; id < workers; id++ {
					total += workerBudget(time.Duration(ms)*time.Millisecond, rate, workers, id)
				}
				if total != int64(ms*rate/1000) {
					t.Fatal(ms, rate, workers, total)
				}
			}
		}
	}
}
