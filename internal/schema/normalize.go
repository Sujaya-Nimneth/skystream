package schema

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"skystream/internal/adsb"
	"skystream/internal/model"
)

// Normalizer converts raw ADS-B objects into typed TelemetryEvent values.
type Normalizer struct {
	contract *Contract
	strict   bool
}

// NewNormalizer builds a normalizer. In strict mode an alt_baro string other
// than "ground" is an error; in lenient mode it is ignored.
func NewNormalizer(c *Contract, strict bool) *Normalizer {
	return &Normalizer{contract: c, strict: strict}
}

// Normalize parses one aircraft object and stamps it with the ingest time.
func (n *Normalizer) Normalize(raw []byte, ingestedAt time.Time) (model.TelemetryEvent, error) {
	return n.NormalizeWithOrigin(raw, ingestedAt, "")
}

// NormalizeWithOrigin distinguishes timestamp-free messages by their Kafka coordinates.
func (n *Normalizer) NormalizeWithOrigin(raw []byte, ingestedAt time.Time, origin string) (model.TelemetryEvent, error) {
	var ac rawAircraft
	if err := json.Unmarshal(raw, &ac); err != nil {
		return model.TelemetryEvent{}, classifyJSONError(err)
	}

	hex := strings.ToLower(strings.TrimSpace(ac.Hex))
	if hex == "" {
		return model.TelemetryEvent{}, &ParseError{Kind: ErrMissingKey, Field: "hex", Detail: "required field is absent or null"}
	}
	if !model.IsICAO24(hex) {
		return model.TelemetryEvent{}, &ParseError{Kind: ErrInvalidValue, Field: "hex", Value: ac.Hex, Detail: "must be six hexadecimal characters"}
	}

	for _, field := range []struct {
		name  string
		value *float64
	}{
		{"lat", ac.Lat},
		{"lon", ac.Lon},
		{"gs", ac.GS},
		{"track", ac.Track},
	} {
		if field.value == nil {
			continue
		}
		if err := n.checkBound(field.name, *field.value); err != nil {
			return model.TelemetryEvent{}, err
		}
	}

	altBaroFt, onGround, err := n.parseAltBaro(ac.AltBaro)
	if err != nil {
		return model.TelemetryEvent{}, err
	}

	verticalRate, err := n.parseVerticalRate(ac.BaroRate)
	if err != nil {
		return model.TelemetryEvent{}, err
	}

	eventTime := ingestedAt
	if ac.Now != nil {
		if observed := adsb.ParseObservedTime(*ac.Now); !observed.IsZero() {
			eventTime = observed
			origin = ""
		}
	}
	event := model.TelemetryEvent{
		EventID:         model.DeterministicEventID(origin, hex, eventTime, raw),
		ICAO24:          hex,
		Callsign:        cleanCallsign(ac.Flight),
		Lat:             ac.Lat,
		Lon:             ac.Lon,
		AltBaroFt:       altBaroFt,
		OnGround:        onGround,
		GroundSpeedKt:   ac.GS,
		TrackDeg:        ac.Track,
		VerticalRateFpm: verticalRate,
		Squawk:          ac.Squawk,
		RawJSON:         append(json.RawMessage(nil), raw...),
		EventTime:       eventTime,
		IngestedAtNS:    ingestedAt.UnixNano(),
	}
	if err := event.Validate(); err != nil {
		return model.TelemetryEvent{}, &ParseError{Kind: ErrInvalidValue, Detail: err.Error()}
	}
	return event, nil
}

type rawAircraft struct {
	Hex      string          `json:"hex"`
	Flight   *string         `json:"flight"`
	Lat      *float64        `json:"lat"`
	Lon      *float64        `json:"lon"`
	AltBaro  json.RawMessage `json:"alt_baro"`
	GS       *float64        `json:"gs"`
	Track    *float64        `json:"track"`
	BaroRate *float64        `json:"baro_rate"`
	Squawk   *string         `json:"squawk"`
	SeenPos  *float64        `json:"seen_pos"`
	Now      *float64        `json:"now"`
}

// parseAltBaro handles the number | "ground" | null union.
func (n *Normalizer) parseAltBaro(raw json.RawMessage) (*int32, *bool, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil, nil
	}

	if trimmed[0] == '"' {
		var value string
		if err := json.Unmarshal(trimmed, &value); err != nil {
			return nil, nil, &ParseError{Kind: ErrUnexpectedType, Field: "alt_baro", Detail: "invalid string"}
		}
		if value == "ground" {
			zero := int32(0)
			onGround := true
			return &zero, &onGround, nil
		}
		if n.strict {
			return nil, nil, &ParseError{Kind: ErrUnexpectedType, Field: "alt_baro", Value: value, Detail: `only "ground" is a valid string value`}
		}
		return nil, nil, nil
	}

	var value float64
	if err := json.Unmarshal(trimmed, &value); err != nil {
		return nil, nil, &ParseError{Kind: ErrUnexpectedType, Field: "alt_baro", Detail: `expected a number, "ground", or null`}
	}
	if err := n.checkBound("alt_baro", value); err != nil {
		return nil, nil, err
	}
	if value < math.MinInt32 || value > math.MaxInt32 {
		return nil, nil, &ParseError{Kind: ErrOutOfBounds, Field: "alt_baro", Value: strconv.FormatFloat(value, 'g', -1, 64), Detail: "outside int32 range"}
	}
	alt := int32(math.Round(value))
	return &alt, nil, nil
}

func (n *Normalizer) parseVerticalRate(value *float64) (*int32, error) {
	if value == nil {
		return nil, nil
	}
	if err := n.checkBound("baro_rate", *value); err != nil {
		return nil, err
	}
	if *value < math.MinInt32 || *value > math.MaxInt32 {
		return nil, &ParseError{Kind: ErrOutOfBounds, Field: "baro_rate", Value: strconv.FormatFloat(*value, 'g', -1, 64), Detail: "outside int32 range"}
	}
	rate := int32(math.Round(*value))
	return &rate, nil
}

func (n *Normalizer) checkBound(field string, value float64) error {
	bound, ok := n.contract.Bounds[field]
	if !ok {
		return nil
	}
	if bound.Min != nil && value < *bound.Min {
		return &ParseError{Kind: ErrOutOfBounds, Field: field, Value: strconv.FormatFloat(value, 'g', -1, 64), Detail: fmt.Sprintf("below minimum %v", *bound.Min)}
	}
	if bound.Max != nil && value > *bound.Max {
		return &ParseError{Kind: ErrOutOfBounds, Field: field, Value: strconv.FormatFloat(value, 'g', -1, 64), Detail: fmt.Sprintf("above maximum %v", *bound.Max)}
	}
	return nil
}

func cleanCallsign(value *string) *string {
	if value == nil {
		return nil
	}
	trimmed := strings.TrimSpace(*value)
	if trimmed == "" {
		return nil
	}
	return &trimmed
}

func classifyJSONError(err error) error {
	var syntax *json.SyntaxError
	if errors.As(err, &syntax) {
		return &ParseError{Kind: ErrMalformedJSON, Detail: syntax.Error()}
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return &ParseError{Kind: ErrMalformedJSON, Detail: "unexpected end of JSON input"}
	}
	var typeErr *json.UnmarshalTypeError
	if errors.As(err, &typeErr) {
		return &ParseError{
			Kind:   ErrUnexpectedType,
			Field:  typeErr.Field,
			Value:  typeErr.Value,
			Detail: fmt.Sprintf("expected %s", typeErr.Type),
		}
	}
	return &ParseError{Kind: ErrMalformedJSON, Detail: err.Error()}
}
