// Package configs exposes versioned configuration assets compiled into the
// binary.
package configs

import _ "embed"

// ADSBV2Schema is the versioned ADS-B v2 contract consumed by internal/schema.
//
//go:embed adsb_v2_schema.json
var ADSBV2Schema []byte
