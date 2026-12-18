// Package adsb polls public ADS-B v2 feeds and normalizes each aircraft object
// into a keyed telemetry envelope.
package adsb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"skystream/internal/model"
)

// TelemetryEnvelope is the wire format written to telemetry.raw. RawPayload
// carries the untouched aircraft object; encoding/json base64-encodes the
// bytes, which round-trips arbitrary payloads, including malformed ones that
// downstream drift detection must inspect.
type TelemetryEnvelope struct {
	EventID      string `json:"event_id"`
	ICAO24       string `json:"icao24"`
	Source       string `json:"source"`
	IngestedAtNS int64  `json:"ingested_at_ns"`
	EventTimeNS  int64  `json:"event_time_ns"`
	RawPayload   []byte `json:"raw_payload"`
}

// EventID derives a deterministic identifier from the aircraft, position age,
// and observation timestamp. A redelivery of the same feed snapshot yields the
// same ID.
//
// Deprecated: use model.DeterministicEventID for new messages.
func EventID(icao24 string, seenPos float64, at time.Time) string {
	h := sha256.New()
	h.Write([]byte(strings.ToLower(strings.TrimSpace(icao24))))
	h.Write([]byte{'|'})
	h.Write([]byte(strconv.FormatFloat(seenPos, 'f', 3, 64)))
	h.Write([]byte{'|'})
	h.Write([]byte(strconv.FormatInt(at.UnixNano(), 10)))
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// Validate checks the fields needed for partitioning and downstream storage.
func (e TelemetryEnvelope) Validate() error {
	var errs []error
	if _, err := hex.DecodeString(e.EventID); len(e.EventID) != 32 || err != nil {
		errs = append(errs, fmt.Errorf("event_id: %q must be 32 hex characters", e.EventID))
	}
	if !model.IsICAO24(e.ICAO24) {
		errs = append(errs, fmt.Errorf("icao24: %q is not a 6-digit hex identifier", e.ICAO24))
	}
	if strings.TrimSpace(e.Source) == "" {
		errs = append(errs, errors.New("source: must not be empty"))
	}
	if e.IngestedAtNS <= 0 {
		errs = append(errs, errors.New("ingested_at_ns: must be positive"))
	}
	if e.EventTimeNS <= 0 {
		errs = append(errs, errors.New("event_time_ns: must be positive"))
	}
	if len(e.RawPayload) == 0 {
		errs = append(errs, errors.New("raw_payload: must not be empty"))
	}
	return errors.Join(errs...)
}

// Publisher is the subset of the Kafka producer used by the ingestor.
type Publisher interface {
	Publish(ctx context.Context, key string, value []byte) error
}

// Source produces envelopes until its context is canceled.
type Source interface {
	Run(ctx context.Context, out chan<- TelemetryEnvelope) error
}

// PublishEnvelopes marshals and publishes envelopes keyed by icao24. It returns
// the number of records handed to the publisher.
func PublishEnvelopes(ctx context.Context, pub Publisher, envs []TelemetryEnvelope) (int, error) {
	for i, env := range envs {
		if err := env.Validate(); err != nil {
			return i, fmt.Errorf("envelope %d: %w", i, err)
		}
		blob, err := json.Marshal(env)
		if err != nil {
			return i, fmt.Errorf("envelope %d: marshal: %w", i, err)
		}
		if err := pub.Publish(ctx, env.ICAO24, blob); err != nil {
			return i, fmt.Errorf("envelope %d: publish: %w", i, err)
		}
	}
	return len(envs), nil
}
