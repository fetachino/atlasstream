package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/broker"
	"github.com/fetachino/atlasstream/internal/domain"
)

type fakeStore struct {
	mu        sync.Mutex
	trace     *[]string
	stored    domain.Event
	created   bool
	createErr error
	getErr    error
	markErr   error
	marks     int
}

func (s *fakeStore) record(label string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.trace != nil {
		*s.trace = append(*s.trace, label)
	}
}

func (s *fakeStore) CreateEvent(_ context.Context, e domain.Event) (bool, error) {
	s.record("create")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.createErr != nil {
		return false, s.createErr
	}
	if s.created {
		s.stored = e
	}
	return s.created, nil
}

func (s *fakeStore) GetEvent(context.Context, uuid.UUID) (domain.Event, error) {
	s.record("get")
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stored, s.getErr
}

func (s *fakeStore) MarkPublished(context.Context, uuid.UUID, time.Time) error {
	s.record("mark")
	s.mu.Lock()
	s.marks++
	err := s.markErr
	s.mu.Unlock()
	return err
}

func (s *fakeStore) getStored() domain.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stored
}

func (s *fakeStore) setStored(e domain.Event) {
	s.mu.Lock()
	s.stored = e
	s.mu.Unlock()
}

type pubCall struct {
	subject string
	payload []byte
	opts    broker.PublishOptions
}

type fakePublisher struct {
	mu    sync.Mutex
	trace *[]string
	calls []pubCall
	err   error
}

func (p *fakePublisher) Publish(_ context.Context, subject string, payload []byte, opts broker.PublishOptions) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.trace != nil {
		*p.trace = append(*p.trace, "publish")
	}
	p.calls = append(p.calls, pubCall{subject: subject, payload: append([]byte(nil), payload...), opts: opts})
	return p.err
}

func (p *fakePublisher) snapshot() []pubCall {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]pubCall(nil), p.calls...)
}

func testInput() domain.CreateEventInput {
	return domain.CreateEventInput{
		ID:          "6f8f6f0e-3c1c-4c5e-9a3e-1a2b3c4d5e6f",
		Type:        "road_closure",
		Source:      "sensor_feed",
		Severity:    3,
		Description: "Main street closed for repairs",
		Latitude:    47.6062,
		Longitude:   -122.3321,
	}
}

func TestIngestPersistsBeforePublishing(t *testing.T) {
	trace := []string{}
	store := &fakeStore{trace: &trace, created: true}
	pub := &fakePublisher{trace: &trace}
	svc := New(store, pub, nil, nil, "events")
	now := time.Now().UTC()
	result, err := svc.Ingest(context.Background(), testInput(), now)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Created || result.Duplicate {
		t.Fatalf("unexpected result: %+v", result)
	}
	want := []string{"create", "publish", "mark"}
	if len(trace) != len(want) {
		t.Fatalf("trace = %v, want %v", trace, want)
	}
	for i := range want {
		if trace[i] != want[i] {
			t.Fatalf("trace = %v, want %v", trace, want)
		}
	}
	calls := pub.snapshot()
	if len(calls) != 1 {
		t.Fatalf("published %d messages, want 1", len(calls))
	}
	if calls[0].opts.MsgID != result.Event.ID.String() {
		t.Fatalf("message ID = %q, want %q", calls[0].opts.MsgID, result.Event.ID)
	}
	if calls[0].subject != "events.raw.road_closure" {
		t.Fatalf("subject = %q", calls[0].subject)
	}
	var published domain.Event
	if err := json.Unmarshal(calls[0].payload, &published); err != nil {
		t.Fatal(err)
	}
	if published.ID != result.Event.ID {
		t.Fatalf("payload ID %s, result ID %s", published.ID, result.Event.ID)
	}
	if result.Event.PublishedAt == nil {
		t.Fatal("published timestamp was not set on the result")
	}
}

func TestIngestDuplicateIsIdempotent(t *testing.T) {
	trace := []string{}
	store := &fakeStore{trace: &trace, created: true}
	pub := &fakePublisher{trace: &trace}
	svc := New(store, pub, nil, nil, "events")
	now := time.Now().UTC()
	first, err := svc.Ingest(context.Background(), testInput(), now)
	if err != nil {
		t.Fatal(err)
	}

	store.created = false
	trace = trace[:0]
	second, err := svc.Ingest(context.Background(), testInput(), now)
	if err != nil {
		t.Fatal(err)
	}
	if !second.Duplicate || second.Created {
		t.Fatalf("unexpected duplicate result: %+v", second)
	}
	if second.Event.ID != first.Event.ID {
		t.Fatal("duplicate returned a different event")
	}
	if len(pub.snapshot()) != 1 {
		t.Fatalf("duplicate republished: %d messages", len(pub.snapshot()))
	}
	if len(trace) != 2 || trace[0] != "create" || trace[1] != "get" {
		t.Fatalf("unexpected duplicate trace: %v", trace)
	}
}

func TestSameAttributesIgnoresJSONKeyOrder(t *testing.T) {
	a := map[string]json.RawMessage{"meta": json.RawMessage(`{"lane_count":2,"reason":"water"}`)}
	b := map[string]json.RawMessage{"meta": json.RawMessage(`{"reason":"water","lane_count":2}`)}
	if !sameAttributes(a, b) {
		t.Fatal("semantically equal attributes should match")
	}
	b["meta"] = json.RawMessage(`{"reason":"water","lane_count":3}`)
	if sameAttributes(a, b) {
		t.Fatal("different attributes should not match")
	}
}

func TestIngestDuplicateWithoutOccurredAtIsIdempotent(t *testing.T) {
	store := &fakeStore{created: true}
	svc := New(store, &fakePublisher{}, nil, nil, "events")
	firstNow := time.Now().UTC()
	if _, err := svc.Ingest(context.Background(), testInput(), firstNow); err != nil {
		t.Fatal(err)
	}

	store.created = false
	second, err := svc.Ingest(context.Background(), testInput(), firstNow.Add(time.Second))
	if err != nil {
		t.Fatalf("retry without occurred_at should be a duplicate: %v", err)
	}
	if !second.Duplicate || second.Created {
		t.Fatalf("unexpected duplicate result: %+v", second)
	}
}

func TestIngestRejectsIDConflict(t *testing.T) {
	store := &fakeStore{created: true}
	pub := &fakePublisher{}
	svc := New(store, pub, nil, nil, "events")
	now := time.Now().UTC()
	if _, err := svc.Ingest(context.Background(), testInput(), now); err != nil {
		t.Fatal(err)
	}

	changed := store.getStored()
	changed.Severity = 5
	store.setStored(changed)
	store.created = false
	if _, err := svc.Ingest(context.Background(), testInput(), now); !errors.Is(err, domain.ErrIDConflict) {
		t.Fatalf("expected ErrIDConflict, got %v", err)
	}
	if len(pub.snapshot()) != 1 {
		t.Fatal("conflicting event was republished")
	}
}

func TestIngestTreatsInvisibleConflictAsIDConflict(t *testing.T) {
	// A UUID may already exist in another tenant while being invisible to this
	// tenant. The insert conflicts but the scoped read returns ErrNotFound.
	store := &fakeStore{created: false, getErr: domain.ErrNotFound}
	pub := &fakePublisher{}
	svc := New(store, pub, nil, nil, "events")
	if _, err := svc.Ingest(context.Background(), testInput(), time.Now().UTC()); !errors.Is(err, domain.ErrIDConflict) {
		t.Fatalf("expected ErrIDConflict, got %v", err)
	}
	if len(pub.snapshot()) != 0 {
		t.Fatal("invisible conflict was published")
	}
}

func TestPublishFailureLeavesEventForReconciler(t *testing.T) {
	store := &fakeStore{created: true}
	pub := &fakePublisher{err: errors.New("nats unavailable")}
	svc := New(store, pub, nil, nil, "events")
	result, err := svc.Ingest(context.Background(), testInput(), time.Now().UTC())
	var publishErr *PublishError
	if !errors.As(err, &publishErr) {
		t.Fatalf("expected PublishError, got %v", err)
	}
	if !result.Created || result.Event.ID == uuid.Nil {
		t.Fatalf("stored event was lost from the result: %+v", result)
	}
	if store.marks != 0 {
		t.Fatal("unpublished event was marked published")
	}
}

func TestValidationRejectsBeforePersisting(t *testing.T) {
	trace := []string{}
	store := &fakeStore{trace: &trace, created: true}
	pub := &fakePublisher{trace: &trace}
	svc := New(store, pub, nil, nil, "events")
	input := testInput()
	input.Severity = 9
	if _, err := svc.Ingest(context.Background(), input, time.Now().UTC()); err == nil {
		t.Fatal("expected validation error")
	}
	if len(trace) != 0 {
		t.Fatalf("invalid event touched storage: %v", trace)
	}
}

func TestMissingPublishedMarkerDoesNotFailIngest(t *testing.T) {
	store := &fakeStore{created: true, markErr: errors.New("write timeout")}
	pub := &fakePublisher{}
	svc := New(store, pub, nil, nil, "events")
	result, err := svc.Ingest(context.Background(), testInput(), time.Now().UTC())
	if err != nil {
		t.Fatalf("published event should succeed: %v", err)
	}
	if !result.Created || len(pub.snapshot()) != 1 {
		t.Fatalf("unexpected result: %+v", result)
	}
}
