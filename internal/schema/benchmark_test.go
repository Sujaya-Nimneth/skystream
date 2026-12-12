package schema

import (
	"testing"
	"time"
)

func BenchmarkDetectorInspect(b *testing.B) {
	c, err := DefaultContract()
	if err != nil {
		b.Fatalf("DefaultContract: %v", err)
	}
	d, err := NewDetector(c, DetectorOptions{})
	if err != nil {
		b.Fatalf("NewDetector: %v", err)
	}
	raw := []byte(validPayload)

	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := d.Inspect(raw); err != nil {
			b.Fatalf("Inspect: %v", err)
		}
	}
}

func BenchmarkNormalizerNormalize(b *testing.B) {
	c, err := DefaultContract()
	if err != nil {
		b.Fatalf("DefaultContract: %v", err)
	}
	n := NewNormalizer(c, true)
	raw := []byte(normalizerPayload)
	at := time.Unix(1700000100, 0)

	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := n.Normalize(raw, at); err != nil {
			b.Fatalf("Normalize: %v", err)
		}
	}
}
