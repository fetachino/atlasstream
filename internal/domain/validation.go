package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

const (
	// MaxDescriptionLength bounds user supplied prose.
	MaxDescriptionLength = 1000
	// MaxSourceLength bounds the producer identifier.
	MaxSourceLength = 64
	// MaxAttributeKeys bounds the number of free-form attributes per event.
	MaxAttributeKeys = 16
	// MaxAttributeBytes bounds each attribute value.
	MaxAttributeBytes = 1024
	// MaxAttributesBytes bounds the serialized attributes object.
	MaxAttributesBytes = 4096
	// MaxEventAge is the oldest accepted occurred_at offset.
	MaxEventAge = 90 * 24 * time.Hour
	// MaxEventSkew is how far in the future an occurred_at may be.
	MaxEventSkew = 5 * time.Minute
)

var (
	sourcePattern  = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{1,63}$`)
	attrKeyPattern = regexp.MustCompile(`^[a-z0-9_]{1,32}$`)
)

// FieldError describes a single validation failure.
type FieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

// ValidationError aggregates field errors. API handlers map it to a 400
// response with a stable machine-readable shape.
type ValidationError struct {
	Details []FieldError `json:"details"`
}

func (v *ValidationError) Error() string {
	if len(v.Details) == 0 {
		return "validation failed"
	}
	parts := make([]string, 0, len(v.Details))
	for _, d := range v.Details {
		parts = append(parts, d.Field+": "+d.Message)
	}
	return "validation failed: " + strings.Join(parts, "; ")
}

// CreateEventInput is the wire representation accepted by POST /api/v1/events.
type CreateEventInput struct {
	ID string `json:"id"`
	// APIKeyName is set by the HTTP layer from the authenticated principal;
	// it is never accepted from request JSON.
	APIKeyName  string                     `json:"-"`
	Type        string                     `json:"type"`
	Source      string                     `json:"source"`
	Severity    int                        `json:"severity"`
	Description string                     `json:"description"`
	Latitude    float64                    `json:"latitude"`
	Longitude   float64                    `json:"longitude"`
	OccurredAt  *time.Time                 `json:"occurred_at"`
	Attributes  map[string]json.RawMessage `json:"attributes"`
}

// Validate normalizes and validates the input, returning a canonical Event.
// now is injected so the accepted time window is deterministic in tests.
func (in CreateEventInput) Validate(now time.Time) (Event, error) {
	details := make([]FieldError, 0, 4)
	add := func(field, format string, args ...any) {
		details = append(details, FieldError{Field: field, Message: fmt.Sprintf(format, args...)})
	}

	var id uuid.UUID
	if strings.TrimSpace(in.ID) != "" {
		parsed, err := uuid.Parse(strings.TrimSpace(in.ID))
		if err != nil {
			add("id", "must be a UUID")
		} else {
			id = parsed
		}
	} else {
		id = uuid.New()
	}

	eventType, err := ParseEventType(in.Type)
	if err != nil {
		add("type", "must be one of %s", joinEventTypes())
	}

	source := strings.ToLower(strings.TrimSpace(in.Source))
	if !sourcePattern.MatchString(source) {
		add("source", "must be 2-64 characters of lowercase letters, digits, dot, dash or underscore")
	}

	if in.Severity < 1 || in.Severity > 5 {
		add("severity", "must be between 1 and 5")
	}

	description := strings.TrimSpace(in.Description)
	if n := utf8.RuneCountInString(description); n < 3 || n > MaxDescriptionLength {
		add("description", "must be between 3 and %d characters", MaxDescriptionLength)
	}

	if math.IsNaN(in.Latitude) || math.IsInf(in.Latitude, 0) || in.Latitude < -90 || in.Latitude > 90 {
		add("latitude", "must be between -90 and 90")
	}
	if math.IsNaN(in.Longitude) || math.IsInf(in.Longitude, 0) || in.Longitude < -180 || in.Longitude > 180 {
		add("longitude", "must be between -180 and 180")
	}

	occurredAt := now
	if in.OccurredAt != nil {
		occurredAt = in.OccurredAt.UTC()
	}
	if occurredAt.Before(now.Add(-MaxEventAge)) {
		add("occurred_at", "must be within the last 90 days")
	}
	if occurredAt.After(now.Add(MaxEventSkew)) {
		add("occurred_at", "must not be more than 5 minutes in the future")
	}

	attributes, err := normalizeAttributes(in.Attributes)
	if err != nil {
		add("attributes", "%s", err.Error())
	}

	if len(details) > 0 {
		return Event{}, &ValidationError{Details: details}
	}

	return Event{
		ID:           id,
		APIKeyName:   strings.TrimSpace(in.APIKeyName),
		Type:         eventType,
		Source:       source,
		Severity:     in.Severity,
		Description:  description,
		Location:     Point{Latitude: in.Latitude, Longitude: in.Longitude},
		OccurredAt:   occurredAt,
		ReceivedAt:   now,
		Status:       StatusAccepted,
		ImpactRadius: ImpactRadiusMeters(eventType, in.Severity),
		Attributes:   attributes,
	}, nil
}

func joinEventTypes() string {
	parts := make([]string, len(AllEventTypes))
	for i, t := range AllEventTypes {
		parts[i] = string(t)
	}
	return strings.Join(parts, ", ")
}

func normalizeAttributes(in map[string]json.RawMessage) (map[string]json.RawMessage, error) {
	if len(in) == 0 {
		return nil, nil
	}
	if len(in) > MaxAttributeKeys {
		return nil, fmt.Errorf("must contain at most %d keys", MaxAttributeKeys)
	}
	out := make(map[string]json.RawMessage, len(in))
	total := 0
	for key, raw := range in {
		if !attrKeyPattern.MatchString(key) {
			return nil, fmt.Errorf("key %q must match [a-z0-9_]{1,32}", key)
		}
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 || !json.Valid(trimmed) {
			return nil, fmt.Errorf("value for %q must be valid JSON", key)
		}
		if len(trimmed) > MaxAttributeBytes {
			return nil, fmt.Errorf("value for %q exceeds %d bytes", key, MaxAttributeBytes)
		}
		total += len(key) + len(trimmed)
		if total > MaxAttributesBytes {
			return nil, fmt.Errorf("serialized attributes exceed %d bytes", MaxAttributesBytes)
		}
		out[key] = append(json.RawMessage(nil), trimmed...)
	}
	return out, nil
}

// ValidateEvent performs a defensive validation of a canonical event message
// arriving from JetStream. It never mutates the event.
func ValidateEvent(e Event) error {
	var details []FieldError
	add := func(field, msg string) { details = append(details, FieldError{Field: field, Message: msg}) }
	if e.ID == uuid.Nil {
		add("id", "must not be empty")
	}
	if !e.Type.Valid() {
		add("type", "unknown event type")
	}
	if e.Severity < 1 || e.Severity > 5 {
		add("severity", "must be between 1 and 5")
	}
	if !e.Location.Valid() {
		add("location", "must be a valid WGS84 point")
	}
	if e.Description == "" {
		add("description", "must not be empty")
	}
	if e.OccurredAt.IsZero() {
		add("occurred_at", "must not be zero")
	}
	if len(details) > 0 {
		return &ValidationError{Details: details}
	}
	return nil
}
