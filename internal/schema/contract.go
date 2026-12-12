// Package schema holds the versioned ADS-B v2 contract, the single-pass drift
// detector, alert deduplication, and the normalizer that produces typed events.
package schema

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"skystream/configs"
)

// JSON type names used by the contract.
const (
	TypeString  = "string"
	TypeNumber  = "number"
	TypeBoolean = "boolean"
	TypeObject  = "object"
	TypeArray   = "array"
	TypeNull    = "null"
)

// Typed parse errors returned by the normalizer and detector.
var (
	ErrMalformedJSON  = errors.New("schema: malformed JSON")
	ErrMissingKey     = errors.New("schema: missing required key")
	ErrOutOfBounds    = errors.New("schema: value out of bounds")
	ErrUnexpectedType = errors.New("schema: unexpected type")
	ErrInvalidValue   = errors.New("schema: invalid value")
)

var validTypes = map[string]bool{
	TypeString:  true,
	TypeNumber:  true,
	TypeBoolean: true,
	TypeObject:  true,
	TypeArray:   true,
	TypeNull:    true,
}

// Contract is the versioned wire contract for one feed.
type Contract struct {
	Version   string            `json:"version"`
	Fields    map[string]Field  `json:"fields"`
	Bounds    map[string]Bound  `json:"bounds"`
	NullSpike NullSpikeContract `json:"null_spike"`
}

// Field describes the allowed JSON types and optional enum values for a field.
type Field struct {
	Types    []string            `json:"types"`
	Required bool                `json:"required,omitempty"`
	Enum     map[string][]string `json:"enum,omitempty"`
}

// Bound is an inclusive numeric sanity range. Either endpoint may be omitted.
type Bound struct {
	Min *float64 `json:"min,omitempty"`
	Max *float64 `json:"max,omitempty"`
}

// NullSpikeContract configures the rolling null-rate detector.
type NullSpikeContract struct {
	Fields    []string `json:"fields"`
	Threshold float64  `json:"threshold"`
	Window    int      `json:"window"`
}

// DefaultContract returns the embedded ADS-B v2 contract.
func DefaultContract() (*Contract, error) {
	return LoadContract(configs.ADSBV2Schema)
}

// LoadContract parses and validates a contract document.
func LoadContract(data []byte) (*Contract, error) {
	var c Contract
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, fmt.Errorf("schema: decode contract: %w", err)
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

// Validate checks the contract for internal consistency.
func (c *Contract) Validate() error {
	var errs []error
	if strings.TrimSpace(c.Version) == "" {
		errs = append(errs, errors.New("schema: contract version must not be empty"))
	}
	if len(c.Fields) == 0 {
		errs = append(errs, errors.New("schema: contract must define at least one field"))
	}

	required := 0
	for name, f := range c.Fields {
		if strings.TrimSpace(name) == "" {
			errs = append(errs, errors.New("schema: field name must not be empty"))
		}
		if len(f.Types) == 0 {
			errs = append(errs, fmt.Errorf("schema: field %q has no types", name))
		}
		for _, t := range f.Types {
			if !validTypes[t] {
				errs = append(errs, fmt.Errorf("schema: field %q has unknown type %q", name, t))
			}
		}
		for typ, values := range f.Enum {
			if !validTypes[typ] {
				errs = append(errs, fmt.Errorf("schema: field %q enum uses unknown type %q", name, typ))
			}
			if !contains(f.Types, typ) {
				errs = append(errs, fmt.Errorf("schema: field %q enum type %q is not allowed", name, typ))
			}
			if len(values) == 0 {
				errs = append(errs, fmt.Errorf("schema: field %q enum %q has no values", name, typ))
			}
		}
		if f.Required {
			required++
		}
	}
	if required == 0 {
		errs = append(errs, errors.New("schema: contract must mark at least one field required"))
	}

	for name, b := range c.Bounds {
		if _, ok := c.Fields[name]; !ok {
			errs = append(errs, fmt.Errorf("schema: bounds reference unknown field %q", name))
		}
		if b.Min == nil && b.Max == nil {
			errs = append(errs, fmt.Errorf("schema: bounds for %q are empty", name))
		}
		if b.Min != nil && b.Max != nil && *b.Min > *b.Max {
			errs = append(errs, fmt.Errorf("schema: bounds for %q have min > max", name))
		}
	}

	if len(c.NullSpike.Fields) == 0 {
		errs = append(errs, errors.New("schema: null_spike.fields must not be empty"))
	}
	for _, name := range c.NullSpike.Fields {
		if _, ok := c.Fields[name]; !ok {
			errs = append(errs, fmt.Errorf("schema: null_spike references unknown field %q", name))
		}
	}
	if c.NullSpike.Threshold <= 0 || c.NullSpike.Threshold > 1 {
		errs = append(errs, fmt.Errorf("schema: null_spike.threshold %v must be within (0, 1]", c.NullSpike.Threshold))
	}
	if c.NullSpike.Window <= 0 {
		errs = append(errs, fmt.Errorf("schema: null_spike.window %d must be positive", c.NullSpike.Window))
	}

	return errors.Join(errs...)
}

func (f Field) allows(observed string) bool {
	return contains(f.Types, observed)
}

func (f Field) expected() string {
	return strings.Join(f.Types, "|")
}

// valueAllowed reports whether an enum constraint accepts value. Fields
// without an enum for the observed type accept any value of that type.
func (f Field) valueAllowed(observed, value string) bool {
	values, ok := f.Enum[observed]
	if !ok {
		return true
	}
	return contains(values, value)
}

func contains(list []string, want string) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}

// ParseError carries structured diagnostics for a record that cannot be
// normalized. Unwrap exposes the sentinel kind for errors.Is.
type ParseError struct {
	Kind   error
	Field  string
	Value  string
	Detail string
}

func (e *ParseError) Error() string {
	switch {
	case e.Field != "" && e.Value != "":
		return fmt.Sprintf("%v: field %q value %q: %s", e.Kind, e.Field, e.Value, e.Detail)
	case e.Field != "":
		return fmt.Sprintf("%v: field %q: %s", e.Kind, e.Field, e.Detail)
	default:
		return fmt.Sprintf("%v: %s", e.Kind, e.Detail)
	}
}

func (e *ParseError) Unwrap() error { return e.Kind }
