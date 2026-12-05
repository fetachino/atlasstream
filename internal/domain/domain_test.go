package domain

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func validInput() CreateEventInput {
	return CreateEventInput{
		Type:        "road_closure",
		Source:      "seattle-dot",
		Severity:    3,
		Description: "Lane closure on 4th Avenue for utility work",
		Latitude:    47.6062,
		Longitude:   -122.3321,
	}
}

func fieldNames(err error) []string {
	var verr *ValidationError
	if !errors.As(err, &verr) {
		return nil
	}
	out := make([]string, len(verr.Details))
	for i, d := range verr.Details {
		out[i] = d.Field
	}
	return out
}

func TestValidateNormalizesEvent(t *testing.T) {
	now := time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC)
	in := validInput()
	in.Source = "  SEATTLE-DOT  "
	in.Description = "  Lane closure on 4th Avenue  "
	in.Attributes = map[string]json.RawMessage{"route": json.RawMessage(`"4th"`)}
	event, err := in.Validate(now)
	if err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if event.Source != "seattle-dot" {
		t.Errorf("source = %q", event.Source)
	}
	if event.Description != "Lane closure on 4th Avenue" {
		t.Errorf("description = %q", event.Description)
	}
	if event.Status != StatusAccepted {
		t.Errorf("status = %q", event.Status)
	}
	if event.ID == uuid.Nil {
		t.Error("expected generated UUID")
	}
	if !event.OccurredAt.Equal(now) || !event.ReceivedAt.Equal(now) {
		t.Errorf("timestamps = %v / %v", event.OccurredAt, event.ReceivedAt)
	}
	if event.ImpactRadius != 250 {
		t.Errorf("impact radius = %d, want 250", event.ImpactRadius)
	}
}

func TestValidateRejectsBadFields(t *testing.T) {
	now := time.Now().UTC()
	tests := []struct {
		name  string
		mut   func(*CreateEventInput)
		field string
	}{
		{"type", func(in *CreateEventInput) { in.Type = "meteor" }, "type"},
		{"severity", func(in *CreateEventInput) { in.Severity = 9 }, "severity"},
		{"latitude", func(in *CreateEventInput) { in.Latitude = 91 }, "latitude"},
		{"longitude", func(in *CreateEventInput) { in.Longitude = -181 }, "longitude"},
		{"source", func(in *CreateEventInput) { in.Source = "UPPER CASE" }, "source"},
		{"description", func(in *CreateEventInput) { in.Description = "  " }, "description"},
		{"old occurred_at", func(in *CreateEventInput) { t := now.Add(-100 * 24 * time.Hour); in.OccurredAt = &t }, "occurred_at"},
		{"future occurred_at", func(in *CreateEventInput) { t := now.Add(time.Hour); in.OccurredAt = &t }, "occurred_at"},
		{"bad attribute key", func(in *CreateEventInput) {
			in.Attributes = map[string]json.RawMessage{"Bad Key": json.RawMessage(`1`)}
		}, "attributes"},
		{"invalid attribute json", func(in *CreateEventInput) {
			in.Attributes = map[string]json.RawMessage{"key": json.RawMessage(`{`)}
		}, "attributes"},
		{"bad id", func(in *CreateEventInput) { in.ID = "not-a-uuid" }, "id"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			in := validInput()
			tc.mut(&in)
			_, err := in.Validate(now)
			if err == nil {
				t.Fatal("expected validation error")
			}
			fields := fieldNames(err)
			if len(fields) != 1 || fields[0] != tc.field {
				t.Fatalf("fields = %v, want [%s]", fields, tc.field)
			}
		})
	}
}

func TestValidateClientSuppliedIDIsPreserved(t *testing.T) {
	id := uuid.New()
	in := validInput()
	in.ID = id.String()
	event, err := in.Validate(time.Now().UTC())
	if err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if event.ID != id {
		t.Errorf("id = %s, want %s", event.ID, id)
	}
}

func TestImpactRadiusScalesAndClamps(t *testing.T) {
	low := ImpactRadiusMeters(TypeTransitDelay, 1)
	mid := ImpactRadiusMeters(TypeTransitDelay, 3)
	high := ImpactRadiusMeters(TypeTransitDelay, 5)
	if !(low < mid && mid < high) {
		t.Fatalf("radius should increase with severity: %d %d %d", low, mid, high)
	}
	if got := ImpactRadiusMeters(TypeTransitDelay, 3); got != 400 {
		t.Errorf("severity 3 radius = %d, want base 400", got)
	}
	if got := ImpactRadiusMeters(TypeAccessibilityObstruction, 1); got < 50 {
		t.Errorf("radius must be clamped at 50, got %d", got)
	}
}

func TestValidateEventRejectsIncompleteEvent(t *testing.T) {
	err := ValidateEvent(Event{})
	if err == nil {
		t.Fatal("expected error")
	}
	fields := fieldNames(err)
	if len(fields) < 4 {
		t.Fatalf("expected several field errors, got %v", fields)
	}
}

func TestEventJSONRoundTrip(t *testing.T) {
	event, err := validInput().Validate(time.Now().UTC())
	if err != nil {
		t.Fatalf("Validate: %v", err)
	}
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(raw), `"latitude":47.6062`) {
		t.Fatalf("unexpected JSON: %s", raw)
	}
	var decoded Event
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.ID != event.ID || decoded.Type != event.Type {
		t.Fatalf("round trip mismatch: %+v", decoded)
	}
}
