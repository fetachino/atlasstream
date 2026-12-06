// Package ingest accepts validated events, persists them before publishing, and
// returns an outcome the HTTP layer can map onto status codes.
package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/broker"
	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/observability"
)

// Store is the persistence subset required by ingestion.
type Store interface {
	CreateEvent(ctx context.Context, e domain.Event) (bool, error)
	GetEvent(ctx context.Context, id uuid.UUID) (domain.Event, error)
	MarkPublished(ctx context.Context, id uuid.UUID, at time.Time) error
}

// Service ingests events. Persistence happens before publication so an event
// that returns 202 cannot be lost if the broker is unavailable; the reconciler
// republishes unpublished rows.
type Service struct {
	store   Store
	pub     broker.Publisher
	metrics *observability.Metrics
	log     *slog.Logger
	prefix  string
}

// New builds an ingestion service.
func New(store Store, pub broker.Publisher, metrics *observability.Metrics, log *slog.Logger, prefix string) *Service {
	if prefix == "" {
		prefix = "events"
	}
	return &Service{store: store, pub: pub, metrics: metrics, log: log, prefix: prefix}
}

// Result reports what happened to an ingestion request.
type Result struct {
	Event     domain.Event
	Created   bool
	Duplicate bool
}

// PublishError means the event is durably stored but was not published to
// JetStream. The caller should retry; the reconciler will also republish it.
type PublishError struct {
	EventID uuid.UUID
	Err     error
}

func (e *PublishError) Error() string {
	return fmt.Sprintf("event %s stored but not published: %v", e.EventID, e.Err)
}

// Unwrap exposes the underlying broker error.
func (e *PublishError) Unwrap() error { return e.Err }

// Ingest validates, stores, and publishes one event. A duplicate ID with
// identical content is reported as a duplicate rather than an error. Reusing
// an ID with different content returns domain.ErrIDConflict.
func (s *Service) Ingest(ctx context.Context, in domain.CreateEventInput, now time.Time) (Result, error) {
	event, err := in.Validate(now)
	if err != nil {
		if s.metrics != nil {
			s.metrics.EventsRejected.WithLabelValues("validation").Inc()
		}
		return Result{}, err
	}

	created, err := s.store.CreateEvent(ctx, event)
	if err != nil {
		return Result{}, fmt.Errorf("store event: %w", err)
	}
	if !created {
		existing, getErr := s.store.GetEvent(ctx, event.ID)
		if errors.Is(getErr, domain.ErrNotFound) {
			// The UUID exists in another tenant. Do not disclose its contents;
			// report a global identifier conflict instead of a server error.
			return Result{}, domain.ErrIDConflict
		}
		if getErr != nil {
			return Result{}, fmt.Errorf("load existing event: %w", getErr)
		}
		if !sameContent(existing, event, in.OccurredAt != nil) {
			return Result{}, domain.ErrIDConflict
		}
		if s.metrics != nil {
			s.metrics.EventsDuplicate.WithLabelValues(string(existing.Type)).Inc()
		}
		return Result{Event: existing, Duplicate: true}, nil
	}

	payload, err := json.Marshal(event)
	if err != nil {
		return Result{}, fmt.Errorf("encode event: %w", err)
	}
	subject := domain.RawEventSubject(s.prefix, event.Type)
	if err := s.pub.Publish(ctx, subject, payload, broker.PublishOptions{
		MsgID: event.ID.String(),
		Headers: map[string]string{
			"event_type":     string(event.Type),
			"schema_version": "1",
		},
	}); err != nil {
		if s.log != nil {
			s.log.Error("event stored but publish failed", "event_id", event.ID, "error", err.Error())
		}
		return Result{Event: event, Created: true}, &PublishError{EventID: event.ID, Err: err}
	}

	event.CreatedAt = now.UTC()
	event.UpdatedAt = now.UTC()
	publishedAt := now.UTC()
	if err := s.store.MarkPublished(ctx, event.ID, publishedAt); err != nil {
		// Publication succeeded, so the event is not lost. Losing the
		// published marker only costs one idempotent duplicate publish later.
		if s.log != nil {
			s.log.Warn("published event marker failed", "event_id", event.ID, "error", err.Error())
		}
	}
	event.PublishedAt = &publishedAt
	if s.metrics != nil {
		s.metrics.EventsIngested.WithLabelValues(string(event.Type)).Inc()
	}
	return Result{Event: event, Created: true}, nil
}

func sameContent(a, b domain.Event, compareOccurredAt bool) bool {
	return a.Type == b.Type &&
		a.Source == b.Source &&
		a.Severity == b.Severity &&
		a.Description == b.Description &&
		a.Location == b.Location &&
		sameAttributes(a.Attributes, b.Attributes) &&
		(!compareOccurredAt || a.OccurredAt.Equal(b.OccurredAt))
}

func sameAttributes(a, b map[string]json.RawMessage) bool {
	if len(a) != len(b) {
		return false
	}
	for key, value := range a {
		other, ok := b[key]
		if !ok {
			return false
		}
		var av, bv any
		if err := json.Unmarshal(value, &av); err != nil {
			return false
		}
		if err := json.Unmarshal(other, &bv); err != nil {
			return false
		}
		if !reflect.DeepEqual(av, bv) {
			return false
		}
	}
	return true
}
