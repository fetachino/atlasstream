package domain

import (
	"testing"
	"time"
)

func BenchmarkValidateCreateEventInput(b *testing.B) {
	now := time.Now().UTC()
	input := CreateEventInput{
		Type:        "road_closure",
		Source:      "benchmark",
		Severity:    3,
		Description: "Benchmark lane closure with a representative description",
		Latitude:    47.6062,
		Longitude:   -122.3321,
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := input.Validate(now); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParseEventType(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := ParseEventType("infrastructure_maintenance"); err != nil {
			b.Fatal(err)
		}
	}
}
