package engine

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
	"github.com/fetachino/atlasstream/internal/observability"
)

type fakeStore struct {
	mu       sync.Mutex
	trace    *[]string
	event    domain.Event
	begin    func(context.Context, uuid.UUID, int) (domain.Event, error)
	complete func(context.Context, uuid.UUID, int) (domain.Enrichment, error)
	failed   []string
	dead     []domain.DeadLetter
}

func (s *fakeStore) record(label string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.trace != nil {
		*s.trace = append(*s.trace, label)
	}
}

func (s *fakeStore) BeginProcessing(ctx context.Context, id uuid.UUID, attempts int) (domain.Event, error) {
	s.record("begin")
	if s.begin != nil {
		return s.begin(ctx, id, attempts)
	}
	e := s.event
	if e.ID == uuid.Nil {
		e = testEvent()
	}
	return e, nil
}

func (s *fakeStore) CompleteProcessing(ctx context.Context, id uuid.UUID, attempts int) (domain.Enrichment, error) {
	s.record("complete")
	if s.complete != nil {
		return s.complete(ctx, id, attempts)
	}
	return domain.Enrichment{}, nil
}

func (s *fakeStore) FailProcessing(ctx context.Context, id uuid.UUID, attempts int, reason string) error {
	s.record("fail")
	s.mu.Lock()
	s.failed = append(s.failed, reason)
	s.mu.Unlock()
	return nil
}

func (s *fakeStore) RecordDeadLetter(ctx context.Context, dl domain.DeadLetter) error {
	s.record("dead")
	s.mu.Lock()
	s.dead = append(s.dead, dl)
	s.mu.Unlock()
	return nil
}

func (s *fakeStore) ListUnpublished(context.Context, time.Time, int) ([]domain.Event, error) {
	return nil, nil
}

func (s *fakeStore) MarkPublished(context.Context, uuid.UUID, time.Time) error {
	s.record("published")
	return nil
}

func (s *fakeStore) counts() (failed, dead int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.failed), len(s.dead)
}

type publishCall struct {
	subject string
	opts    broker.PublishOptions
	payload []byte
}

type capturePublisher struct {
	mu    sync.Mutex
	calls []publishCall
	err   error
}

func (p *capturePublisher) Publish(_ context.Context, subject string, payload []byte, opts broker.PublishOptions) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, publishCall{subject: subject, opts: opts, payload: append([]byte(nil), payload...)})
	return p.err
}

func (p *capturePublisher) snapshot() []publishCall {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]publishCall(nil), p.calls...)
}

type fakeDelivery struct {
	mu       sync.Mutex
	trace    *[]string
	subject  string
	data     []byte
	num      uint64
	acks     int
	naks     int
	terms    int
	nakDelay time.Duration
	ackErr   error
}

func newDelivery(e domain.Event, attempts uint64) *fakeDelivery {
	payload, _ := json.Marshal(e)
	return &fakeDelivery{subject: "events.raw." + string(e.Type), data: payload, num: attempts}
}

func (d *fakeDelivery) Subject() string            { return d.subject }
func (d *fakeDelivery) Data() []byte               { return d.data }
func (d *fakeDelivery) Headers() map[string]string { return nil }
func (d *fakeDelivery) NumDelivered() uint64       { return d.num }

func (d *fakeDelivery) Ack(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.acks++
	if d.trace != nil {
		*d.trace = append(*d.trace, "ack")
	}
	return d.ackErr
}

func (d *fakeDelivery) Nak(_ context.Context, delay time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.naks++
	d.nakDelay = delay
	if d.trace != nil {
		*d.trace = append(*d.trace, "nak")
	}
	return nil
}

func (d *fakeDelivery) Term(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.terms++
	return nil
}

func testEvent() domain.Event {
	return domain.Event{
		ID:           uuid.MustParse("6f8f6f0e-3c1c-4c5e-9a3e-1a2b3c4d5e6f"),
		Type:         domain.TypeRoadClosure,
		Source:       "test",
		Severity:     3,
		Description:  "Test closure",
		Location:     domain.Point{Latitude: 47.6, Longitude: -122.3},
		OccurredAt:   time.Now().UTC(),
		ReceivedAt:   time.Now().UTC(),
		Status:       domain.StatusAccepted,
		ImpactRadius: 250,
	}
}

func newTestEngine(store *fakeStore, pub *capturePublisher) *Engine {
	e := New(Config{
		Workers: 1, QueueDepth: 4, ProcessTimeout: time.Second, MaxAttempts: 3,
		RetryBase: 10 * time.Millisecond, RetryMax: 20 * time.Millisecond,
	}, store, nil, pub, nil, nil)
	e.runCtx = context.Background()
	return e
}

func TestProcessAcknowledgesOnlyAfterPersist(t *testing.T) {
	trace := []string{}
	ev := testEvent()
	store := &fakeStore{trace: &trace, event: ev}
	pub := &capturePublisher{}
	delivery := newDelivery(ev, 1)
	delivery.trace = &trace
	newTestEngine(store, pub).processDelivery(delivery)

	want := []string{"begin", "complete", "ack"}
	if len(trace) != len(want) {
		t.Fatalf("trace = %v, want %v", trace, want)
	}
	for i := range want {
		if trace[i] != want[i] {
			t.Fatalf("trace = %v, want %v", trace, want)
		}
	}
}

func TestStorageFailureSchedulesRetry(t *testing.T) {
	store := &fakeStore{begin: func(context.Context, uuid.UUID, int) (domain.Event, error) {
		return domain.Event{}, errors.New("connection refused")
	}}
	delivery := newDelivery(testEvent(), 1)
	newTestEngine(store, &capturePublisher{}).processDelivery(delivery)

	if delivery.acks != 0 || delivery.naks != 1 {
		t.Fatalf("acks=%d naks=%d, want 0/1", delivery.acks, delivery.naks)
	}
	if delivery.nakDelay <= 0 {
		t.Fatal("retry delay must be positive")
	}
	if failed, dead := store.counts(); failed != 1 || dead != 0 {
		t.Fatalf("failed=%d dead=%d, want 1/0", failed, dead)
	}
}

func TestExhaustedAttemptsDeadLetter(t *testing.T) {
	store := &fakeStore{begin: func(context.Context, uuid.UUID, int) (domain.Event, error) {
		return domain.Event{}, errors.New("database is down")
	}}
	pub := &capturePublisher{}
	delivery := newDelivery(testEvent(), 3)
	newTestEngine(store, pub).processDelivery(delivery)

	if delivery.acks != 1 || delivery.naks != 0 {
		t.Fatalf("acks=%d naks=%d, want 1/0", delivery.acks, delivery.naks)
	}
	calls := pub.snapshot()
	if len(calls) != 1 || calls[0].subject != "events.dlq.road_closure" {
		t.Fatalf("unexpected dead letter publishes: %+v", calls)
	}
	if calls[0].opts.MsgID == "" {
		t.Fatal("dead letter must carry a stable message ID")
	}
	if _, dead := store.counts(); dead != 1 {
		t.Fatalf("dead letters recorded = %d, want 1", dead)
	}
}

func TestDuplicateTerminalEventIsAcknowledged(t *testing.T) {
	trace := []string{}
	store := &fakeStore{trace: &trace, begin: func(context.Context, uuid.UUID, int) (domain.Event, error) {
		return domain.Event{}, domain.ErrAlreadyProcessed
	}}
	delivery := newDelivery(testEvent(), 2)
	delivery.trace = &trace
	newTestEngine(store, &capturePublisher{}).processDelivery(delivery)

	if delivery.acks != 1 || delivery.naks != 0 {
		t.Fatalf("acks=%d naks=%d, want 1/0", delivery.acks, delivery.naks)
	}
	if len(trace) != 2 || trace[0] != "begin" || trace[1] != "ack" {
		t.Fatalf("duplicate should skip persistence, trace=%v", trace)
	}
}

func TestInvalidPayloadIsDeadLetteredWithoutDatabase(t *testing.T) {
	store := &fakeStore{}
	pub := &capturePublisher{}
	delivery := &fakeDelivery{subject: "events.raw.road_closure", data: []byte("{"), num: 1}
	newTestEngine(store, pub).processDelivery(delivery)

	if delivery.acks != 1 {
		t.Fatalf("acks=%d, want 1", delivery.acks)
	}
	calls := pub.snapshot()
	if len(calls) != 1 || calls[0].subject != "events.dlq.invalid" {
		t.Fatalf("unexpected publishes: %+v", calls)
	}
	if _, dead := store.counts(); dead != 0 {
		t.Fatal("malformed payload cannot be recorded against an event ID")
	}
}

func TestProcessingTimeoutSchedulesRetry(t *testing.T) {
	store := &fakeStore{begin: func(ctx context.Context, _ uuid.UUID, _ int) (domain.Event, error) {
		<-ctx.Done()
		return domain.Event{}, ctx.Err()
	}}
	e := New(Config{
		Workers: 1, QueueDepth: 1, ProcessTimeout: 25 * time.Millisecond,
		MaxAttempts: 3, RetryBase: time.Millisecond, RetryMax: 2 * time.Millisecond,
	}, store, nil, &capturePublisher{}, nil, nil)
	e.runCtx = context.Background()
	delivery := newDelivery(testEvent(), 1)
	start := time.Now()
	e.processDelivery(delivery)
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("processing deadline was not enforced: %v", elapsed)
	}
	if delivery.naks != 1 || delivery.acks != 0 {
		t.Fatalf("acks=%d naks=%d, want 0/1", delivery.acks, delivery.naks)
	}
}

func TestBackoffStaysWithinBounds(t *testing.T) {
	e := &Engine{cfg: Config{RetryBase: 100 * time.Millisecond, RetryMax: 400 * time.Millisecond}}
	for attempt := 1; attempt <= 10; attempt++ {
		delay := e.backoff(attempt)
		if delay < 50*time.Millisecond || delay > 400*time.Millisecond {
			t.Fatalf("attempt %d delay %v outside bounds", attempt, delay)
		}
	}
}

type idleConsumer struct{}

func (idleConsumer) Fetch(ctx context.Context, _ int, _ time.Duration) ([]broker.Delivery, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (idleConsumer) Stats(context.Context) (broker.ConsumerStats, error) {
	return broker.ConsumerStats{}, nil
}

func (idleConsumer) Close() {}

func TestTerminatedWorkerRestarts(t *testing.T) {
	metrics := observability.NewMetrics("test")
	e := New(Config{
		Workers: 1, QueueDepth: 1, WorkerRestartDelay: 5 * time.Millisecond,
		FetchWait: time.Millisecond, ReconcileInterval: time.Hour,
	}, &fakeStore{}, idleConsumer{}, &capturePublisher{}, metrics, nil)
	if err := e.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		start := time.Now()
		err := e.Shutdown(ctx)
		if err == nil && time.Since(start) > time.Second {
			t.Logf("shutdown took %v", time.Since(start))
		}
		if err != nil {
			t.Logf("shutdown error: %v", err)
		}
	})

	var terminated bool
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if e.TerminateWorker() {
			terminated = true
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !terminated {
		t.Fatal("no worker was available to terminate")
	}

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if metricValue(t, metrics, "atlas_worker_restarts_total") >= 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("supervisor did not restart the terminated worker")
}

func metricValue(t *testing.T, metrics *observability.Metrics, name string) float64 {
	t.Helper()
	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if metric.GetCounter() != nil {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func BenchmarkProcessDelivery(b *testing.B) {
	ev := testEvent()
	store := &fakeStore{event: ev}
	pub := &capturePublisher{}
	e := newTestEngine(store, pub)
	payload, _ := json.Marshal(ev)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d := &fakeDelivery{subject: "events.raw.road_closure", data: payload, num: 1}
		e.processDelivery(d)
	}
}
