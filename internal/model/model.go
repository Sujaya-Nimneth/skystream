// Package model defines the normalized telemetry domain types that travel
// between the ingestor, processor, and ClickHouse sink.
package model

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// TelemetryEvent is one normalized ADS-B observation.
type TelemetryEvent struct {
	EventID         string          `json:"event_id"`
	ICAO24          string          `json:"icao24"`
	Callsign        *string         `json:"callsign,omitempty"`
	Lat             *float64        `json:"lat,omitempty"`
	Lon             *float64        `json:"lon,omitempty"`
	AltBaroFt       *int32          `json:"alt_baro_ft,omitempty"`
	OnGround        *bool           `json:"on_ground,omitempty"`
	GroundSpeedKt   *float64        `json:"ground_speed_kt,omitempty"`
	TrackDeg        *float64        `json:"track_deg,omitempty"`
	VerticalRateFpm *int32          `json:"vertical_rate_fpm,omitempty"`
	Squawk          *string         `json:"squawk,omitempty"`
	RawJSON         json.RawMessage `json:"raw_json"`
	EventTime       time.Time       `json:"event_time"`
	IngestedAtNS    int64           `json:"ingested_at_ns"`
	PersistedAtNS   int64           `json:"persisted_at_ns"`
	E2ELatencyMS    float64         `json:"e2e_latency_ms"`
}

// Validate checks the invariants required by the storage schema.
func (e TelemetryEvent) Validate() error {
	var errs []error
	if !IsICAO24(e.ICAO24) {
		errs = append(errs, fmt.Errorf("icao24: %q is not a 6-digit hex identifier", e.ICAO24))
	}
	if e.EventTime.IsZero() {
		errs = append(errs, errors.New("event_time: must be set"))
	}
	if e.IngestedAtNS <= 0 {
		errs = append(errs, errors.New("ingested_at_ns: must be positive"))
	}
	if e.Lat != nil && (*e.Lat < -90 || *e.Lat > 90) {
		errs = append(errs, fmt.Errorf("lat: %v is outside [-90, 90]", *e.Lat))
	}
	if e.Lon != nil && (*e.Lon < -180 || *e.Lon > 180) {
		errs = append(errs, fmt.Errorf("lon: %v is outside [-180, 180]", *e.Lon))
	}
	if len(e.RawJSON) > 0 && !json.Valid(e.RawJSON) {
		errs = append(errs, errors.New("raw_json: must be valid JSON"))
	}
	return errors.Join(errs...)
}

// MarkPersisted records the sink acknowledgment time and derives the
// end-to-end latency. It must be called only after ClickHouse acknowledges the
// batch containing the event.
func (e *TelemetryEvent) MarkPersisted(at time.Time) {
	e.PersistedAtNS = at.UnixNano()
	if e.IngestedAtNS > 0 {
		e.E2ELatencyMS = float64(e.PersistedAtNS-e.IngestedAtNS) / float64(time.Millisecond)
	}
}

// DeterministicEventID derives a stable 128-bit identifier from the source,
// aircraft, event time, and raw message. Redeliveries of the same message
// produce the same ID, which makes ReplacingMergeTree deduplication effective.
func DeterministicEventID(source, icao24 string, eventTime time.Time, raw []byte) string {
	h := sha256.New()
	h.Write([]byte(source))
	h.Write([]byte{0})
	h.Write([]byte(strings.ToLower(icao24)))
	h.Write([]byte{0})
	var ts [8]byte
	binary.BigEndian.PutUint64(ts[:], uint64(eventTime.UnixNano()))
	h.Write(ts[:])
	h.Write(raw)
	sum := h.Sum(nil)
	return hex.EncodeToString(sum[:16])
}

// IsICAO24 reports whether s is a six-character hexadecimal ICAO address.
func IsICAO24(s string) bool {
	if len(s) != 6 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= '0' && c <= '9':
		case c >= 'a' && c <= 'f':
		case c >= 'A' && c <= 'F':
		default:
			return false
		}
	}
	return true
}

// DriftKind enumerates the schema-drift classifications stored in
// schema_drift_events. The values must match the ClickHouse Enum8 definition.
type DriftKind string

const (
	DriftNewField        DriftKind = "new_field"
	DriftTypeMismatch    DriftKind = "type_mismatch"
	DriftMissingRequired DriftKind = "missing_required"
	DriftNullSpike       DriftKind = "null_spike"
)

// SchemaDriftEvent records one detected deviation from the expected message
// schema.
type SchemaDriftEvent struct {
	DriftTime       time.Time `json:"drift_time"`
	FieldPath       string    `json:"field_path"`
	Kind            DriftKind `json:"drift_kind"`
	ExpectedType    string    `json:"expected_type"`
	ObservedType    string    `json:"observed_type"`
	SampleValue     string    `json:"sample_value"`
	OccurrenceCount uint64    `json:"occurrence_count"`
}

// MaxDLQPayloadBytes bounds the raw payload retained for a failed message.
const MaxDLQPayloadBytes = 8 << 10

// DLQEvent records a message that could not be processed.
type DLQEvent struct {
	FailedAt      time.Time `json:"failed_at"`
	Topic         string    `json:"topic"`
	Partition     int32     `json:"partition"`
	Offset        int64     `json:"offset"`
	ConsumerGroup string    `json:"consumer_group"`
	ErrorCategory string    `json:"error_category"`
	ErrorMessage  string    `json:"error_message"`
	RawPayload    string    `json:"raw_payload"`
	PayloadBytes  uint32    `json:"payload_bytes"`
	Truncated     bool      `json:"truncated"`
}

// TruncatePayload stores at most MaxDLQPayloadBytes of raw and reports the
// original size and whether truncation occurred.
func TruncatePayload(raw []byte) (payload string, size uint32, truncated bool) {
	size = uint32(len(raw))
	if len(raw) <= MaxDLQPayloadBytes {
		return string(raw), size, false
	}
	return string(raw[:MaxDLQPayloadBytes]), size, true
}
