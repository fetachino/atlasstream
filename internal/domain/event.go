// Package domain defines AtlasStream's core event model, event types, status
// transitions, and validation rules. It has no dependency on storage or
// transport so it can be reused by the API, the processing engine, and tests.
package domain

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
)

// EventType identifies the class of infrastructure disruption.
type EventType string

// Supported event types. The set is closed; unknown types are rejected at
// ingestion so that metrics and impact rules stay bounded.
const (
	TypeRoadClosure               EventType = "road_closure"
	TypeTransitDelay              EventType = "transit_delay"
	TypePowerOutage               EventType = "power_outage"
	TypeSevereWeather             EventType = "severe_weather"
	TypeAccessibilityObstruction  EventType = "accessibility_obstruction"
	TypeInfrastructureMaintenance EventType = "infrastructure_maintenance"
	TypeEmergencyDisruption       EventType = "emergency_disruption"
)

// AllEventTypes lists every accepted event type in a stable order.
var AllEventTypes = []EventType{
	TypeRoadClosure,
	TypeTransitDelay,
	TypePowerOutage,
	TypeSevereWeather,
	TypeAccessibilityObstruction,
	TypeInfrastructureMaintenance,
	TypeEmergencyDisruption,
}

// ParseEventType parses and validates an event type.
func ParseEventType(s string) (EventType, error) {
	t := EventType(strings.ToLower(strings.TrimSpace(s)))
	if !t.Valid() {
		return "", fmt.Errorf("unknown event type %q", s)
	}
	return t, nil
}

// Valid reports whether t is a supported event type.
func (t EventType) Valid() bool {
	for _, known := range AllEventTypes {
		if t == known {
			return true
		}
	}
	return false
}

// BaseImpactRadiusMeters is the nominal disruption radius for each event type
// at severity 3. Actual radius scales with severity; see ImpactRadiusMeters.
func (t EventType) BaseImpactRadiusMeters() int {
	switch t {
	case TypeRoadClosure:
		return 250
	case TypeTransitDelay:
		return 400
	case TypePowerOutage:
		return 600
	case TypeSevereWeather:
		return 1500
	case TypeAccessibilityObstruction:
		return 150
	case TypeInfrastructureMaintenance:
		return 300
	case TypeEmergencyDisruption:
		return 800
	default:
		return 500
	}
}

// ImpactRadiusMeters returns the radius used to decide which neighborhoods and
// assets an event affects. Radius scales linearly with severity around the
// nominal severity-3 value and is clamped to a sane range. The formula is
// documented in the README and is intentionally simple to reason about.
func ImpactRadiusMeters(t EventType, severity int) int {
	if severity < 1 {
		severity = 1
	}
	if severity > 5 {
		severity = 5
	}
	r := t.BaseImpactRadiusMeters() * severity / 3
	if r < 50 {
		return 50
	}
	if r > 5000 {
		return 5000
	}
	return r
}

// Status describes where an event is in the processing lifecycle.
type Status string

// Event lifecycle states. accepted and failed are non-terminal; processed and
// dead_lettered are terminal.
const (
	StatusAccepted     Status = "accepted"
	StatusProcessing   Status = "processing"
	StatusProcessed    Status = "processed"
	StatusFailed       Status = "failed"
	StatusDeadLettered Status = "dead_lettered"
)

// Valid reports whether s is a known status.
func (s Status) Valid() bool {
	switch s {
	case StatusAccepted, StatusProcessing, StatusProcessed, StatusFailed, StatusDeadLettered:
		return true
	}
	return false
}

// Point is a WGS84 coordinate. Latitude and longitude are stored in degrees,
// which is the representation used by the API and the canonical event message.
type Point struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

// Valid reports whether the point is finite and within WGS84 bounds.
func (p Point) Valid() bool {
	if math.IsNaN(p.Latitude) || math.IsInf(p.Latitude, 0) {
		return false
	}
	if math.IsNaN(p.Longitude) || math.IsInf(p.Longitude, 0) {
		return false
	}
	return p.Latitude >= -90 && p.Latitude <= 90 && p.Longitude >= -180 && p.Longitude <= 180
}

// Event is the canonical representation of an infrastructure disruption.
type Event struct {
	ID           uuid.UUID                  `json:"id"`
	TenantID     string                     `json:"tenant_id"`
	APIKeyName   string                     `json:"-"`
	Type         EventType                  `json:"type"`
	Source       string                     `json:"source"`
	Severity     int                        `json:"severity"`
	Description  string                     `json:"description"`
	Location     Point                      `json:"location"`
	OccurredAt   time.Time                  `json:"occurred_at"`
	ReceivedAt   time.Time                  `json:"received_at"`
	Status       Status                     `json:"status"`
	Attempts     int                        `json:"attempts"`
	ImpactRadius int                        `json:"impact_radius_m"`
	Attributes   map[string]json.RawMessage `json:"attributes,omitempty"`
	LastError    string                     `json:"last_error,omitempty"`
	PublishedAt  *time.Time                 `json:"published_at,omitempty"`
	ProcessedAt  *time.Time                 `json:"processed_at,omitempty"`
	CreatedAt    time.Time                  `json:"created_at"`
	UpdatedAt    time.Time                  `json:"updated_at"`
}

// AreaImpact describes a neighborhood affected by an event.
type AreaImpact struct {
	NeighborhoodID string  `json:"neighborhood_id"`
	Name           string  `json:"name"`
	DistanceM      float64 `json:"distance_m"`
	Contains       bool    `json:"contains"`
}

// AssetImpact describes an infrastructure asset affected by an event.
type AssetImpact struct {
	AssetID   string  `json:"asset_id"`
	Name      string  `json:"name"`
	AssetType string  `json:"asset_type"`
	DistanceM float64 `json:"distance_m"`
}

// Enrichment is the geographic context attached to a processed event.
type Enrichment struct {
	Neighborhoods []AreaImpact  `json:"neighborhoods"`
	Assets        []AssetImpact `json:"assets"`
}

// DeadLetter records an event that exhausted its processing attempts or failed
// validation permanently.
type DeadLetter struct {
	EventID  uuid.UUID       `json:"event_id"`
	Subject  string          `json:"subject"`
	Reason   string          `json:"reason"`
	Attempts int             `json:"attempts"`
	Payload  json.RawMessage `json:"payload"`
	FailedAt time.Time       `json:"failed_at"`
}

// DeadLetterEventSubject builds the JetStream subject for a dead letter.
func DeadLetterEventSubject(prefix string, t EventType) string {
	return fmt.Sprintf("%s.dlq.%s", prefix, t)
}

// RawEventSubject builds the JetStream subject used to route a new event.
func RawEventSubject(prefix string, t EventType) string {
	return fmt.Sprintf("%s.raw.%s", prefix, t)
}
