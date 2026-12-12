package schema

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"skystream/internal/model"
)

const (
	maxDepth      = 64
	maxSampleSize = 64
)

// Drift is one detected deviation from the contract.
type Drift struct {
	Kind         model.DriftKind
	FieldPath    string
	ExpectedType string
	ObservedType string
	SampleValue  string
}

// DetectorOptions overrides the contract's null-spike window.
type DetectorOptions struct {
	NullWindow    int
	NullThreshold float64
	WatchedFields []string
}

// Detector inspects raw payloads in one byte pass. It is stateful because of
// the rolling null window and is not safe for concurrent use; give each
// consumer goroutine its own detector.
type Detector struct {
	fields     map[string]Field
	required   map[string]int
	watched    map[string]int
	watchOrder []string
	windows    []*nullWindow
}

// NewDetector builds a detector from a contract.
func NewDetector(c *Contract, opts DetectorOptions) (*Detector, error) {
	if c == nil {
		return nil, errors.New("schema: nil contract")
	}

	d := &Detector{
		fields:   c.Fields,
		required: make(map[string]int),
		watched:  make(map[string]int),
	}

	requiredCount := 0
	for name, f := range c.Fields {
		if !f.Required {
			continue
		}
		if requiredCount >= 64 {
			return nil, errors.New("schema: more than 64 required fields")
		}
		d.required[name] = requiredCount
		requiredCount++
	}

	fields := opts.WatchedFields
	if len(fields) == 0 {
		fields = c.NullSpike.Fields
	}
	windowSize := opts.NullWindow
	if windowSize <= 0 {
		windowSize = c.NullSpike.Window
	}
	threshold := opts.NullThreshold
	if threshold <= 0 {
		threshold = c.NullSpike.Threshold
	}
	if windowSize <= 0 {
		return nil, errors.New("schema: null window must be positive")
	}
	if threshold <= 0 || threshold > 1 {
		return nil, fmt.Errorf("schema: null threshold %v must be within (0, 1]", threshold)
	}

	seen := make(map[string]bool, len(fields))
	for _, name := range fields {
		if seen[name] {
			continue
		}
		seen[name] = true
		if _, ok := c.Fields[name]; !ok {
			return nil, fmt.Errorf("schema: watched field %q is not in the contract", name)
		}
		if len(d.watchOrder) >= 64 {
			return nil, errors.New("schema: more than 64 watched fields")
		}
		d.watched[name] = len(d.watchOrder)
		d.watchOrder = append(d.watchOrder, name)
		d.windows = append(d.windows, &nullWindow{
			buf:       make([]bool, windowSize),
			threshold: threshold,
		})
	}

	return d, nil
}

// Inspect classifies one raw payload. A nil error with no drifts means the
// payload conforms. Malformed JSON and non-object payloads return typed errors.
func (d *Detector) Inspect(raw []byte) ([]Drift, error) {
	sc := &jsonScanner{data: raw}
	sc.skipSpace()
	if sc.eof() {
		return nil, fmt.Errorf("%w: empty input", ErrMalformedJSON)
	}
	if sc.peek() != '{' {
		return nil, &ParseError{Kind: ErrUnexpectedType, Detail: "top-level value must be an object"}
	}
	sc.pos++

	var drifts []Drift
	var seenMask, nullMask, requiredSeen uint64

	sc.skipSpace()
	closed := false
	if !sc.eof() && sc.peek() == '}' {
		sc.pos++
		closed = true
	}

	for !closed {
		sc.skipSpace()
		keyStart, keyEnd, err := sc.scanString()
		if err != nil {
			return nil, malformed(err)
		}
		sc.skipSpace()
		if err := sc.expect(':'); err != nil {
			return nil, malformed(err)
		}
		kind, valueStart, valueEnd, err := sc.scanValue(0)
		if err != nil {
			return nil, malformed(err)
		}

		keyBytes := raw[keyStart:keyEnd]
		spec, known := d.fields[string(keyBytes)]
		if !known {
			drifts = append(drifts, Drift{
				Kind:         model.DriftNewField,
				FieldPath:    string(keyBytes),
				ObservedType: kind,
				SampleValue:  sampleFor(raw, kind, valueStart, valueEnd),
			})
		} else {
			if idx, watched := d.watched[string(keyBytes)]; watched {
				seenMask |= 1 << idx
				if kind == TypeNull {
					nullMask |= 1 << idx
				}
			}

			skipTypeCheck := false
			if bit, required := d.required[string(keyBytes)]; required {
				requiredSeen |= 1 << bit
				if kind == TypeNull {
					drifts = append(drifts, Drift{
						Kind:         model.DriftMissingRequired,
						FieldPath:    string(keyBytes),
						ObservedType: kind,
					})
					skipTypeCheck = true
				}
			}

			if !skipTypeCheck {
				allowed := spec.allows(kind)
				if allowed && kind == TypeString {
					if values, hasEnum := spec.Enum[TypeString]; hasEnum {
						if !contains(values, string(raw[valueStart:valueEnd])) {
							allowed = false
						}
					}
				}
				if !allowed {
					drifts = append(drifts, Drift{
						Kind:         model.DriftTypeMismatch,
						FieldPath:    string(keyBytes),
						ExpectedType: spec.expected(),
						ObservedType: kind,
						SampleValue:  sampleFor(raw, kind, valueStart, valueEnd),
					})
				}
			}
		}

		sc.skipSpace()
		if sc.eof() {
			return nil, malformed(errUnexpectedEnd)
		}
		switch sc.peek() {
		case ',':
			sc.pos++
		case '}':
			sc.pos++
			closed = true
		default:
			return nil, malformed(errors.New("expected ',' or '}'"))
		}
	}

	if err := sc.checkEOF(); err != nil {
		return nil, malformed(err)
	}

	for name, bit := range d.required {
		if requiredSeen&(1<<bit) == 0 {
			drifts = append(drifts, Drift{
				Kind:         model.DriftMissingRequired,
				FieldPath:    name,
				ObservedType: "missing",
			})
		}
	}

	for i, name := range d.watchOrder {
		isNull := seenMask&(1<<i) == 0 || nullMask&(1<<i) != 0
		alerted, rate := d.windows[i].observe(isNull)
		if alerted {
			drifts = append(drifts, Drift{
				Kind:         model.DriftNullSpike,
				FieldPath:    name,
				ExpectedType: "non-null",
				ObservedType: TypeNull,
				SampleValue:  strconv.FormatFloat(rate, 'f', 3, 64),
			})
		}
	}

	return drifts, nil
}

func malformed(err error) error {
	return fmt.Errorf("%w: %v", ErrMalformedJSON, err)
}

func sampleFor(data []byte, kind string, start, end int) string {
	switch kind {
	case TypeString, TypeNumber:
		return truncate(string(data[start:end]))
	case TypeBoolean:
		return string(data[start:end])
	case TypeObject:
		return "{}"
	case TypeArray:
		return "[]"
	default:
		return ""
	}
}

func truncate(s string) string {
	if len(s) <= maxSampleSize {
		return s
	}
	return strings.ToValidUTF8(s[:maxSampleSize], "")
}

type nullWindow struct {
	buf       []bool
	idx       int
	filled    int
	nulls     int
	threshold float64
	alerted   bool
}

// observe records one observation and reports a threshold crossing exactly
// once until the rate falls back below the threshold.
func (w *nullWindow) observe(isNull bool) (bool, float64) {
	if w.filled == len(w.buf) {
		if w.buf[w.idx] {
			w.nulls--
		}
	} else {
		w.filled++
	}
	w.buf[w.idx] = isNull
	if isNull {
		w.nulls++
	}
	w.idx = (w.idx + 1) % len(w.buf)

	rate := float64(w.nulls) / float64(w.filled)
	if w.filled < len(w.buf) {
		return false, rate
	}
	if rate >= w.threshold {
		if !w.alerted {
			w.alerted = true
			return true, rate
		}
		return false, rate
	}
	w.alerted = false
	return false, rate
}
