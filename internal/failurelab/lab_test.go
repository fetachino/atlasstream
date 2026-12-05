package failurelab

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/fetachino/atlasstream/internal/config"
)

type fakeEngine struct {
	mu          sync.Mutex
	terminated  int
	workersOff  bool
	consumerOff bool
}

func (f *fakeEngine) TerminateWorker() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.terminated++
	return true
}

func (f *fakeEngine) SetWorkersPaused(paused bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.workersOff = paused
}

func (f *fakeEngine) SetConsumerPaused(paused bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.consumerOff = paused
}

func (f *fakeEngine) snapshot() (int, bool, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.terminated, f.workersOff, f.consumerOff
}

func newLab() *Controller {
	return New(config.FailureLab{Enabled: true, Token: "test-token"}, nil, nil)
}

func TestDisabledLabRejectsActivation(t *testing.T) {
	lab := New(config.FailureLab{}, nil, nil)
	if lab.Enabled() {
		t.Fatal("zero-value lab must be disabled")
	}
	if _, err := lab.Activate(ModeDBUnavailable, time.Second, nil); !errors.Is(err, ErrDisabled) {
		t.Fatalf("expected ErrDisabled, got %v", err)
	}
	if err := lab.StoreError(context.Background()); err != nil {
		t.Fatalf("disabled lab must not inject: %v", err)
	}
}

func TestDBUnavailableRecovers(t *testing.T) {
	lab := newLab()
	state, err := lab.Activate(ModeDBUnavailable, time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Active || state.Mode != ModeDBUnavailable {
		t.Fatalf("unexpected state: %+v", state)
	}
	if !errors.Is(lab.StoreError(context.Background()), ErrUnavailable) {
		t.Fatal("expected an unavailable database error")
	}
	lab.Stop()
	if lab.DatabaseUnavailable() {
		t.Fatal("fault remained active after Stop")
	}
	if err := lab.StoreError(context.Background()); err != nil {
		t.Fatalf("store must recover: %v", err)
	}
}

func TestDBSlowHonorsContext(t *testing.T) {
	lab := newLab()
	if _, err := lab.Activate(ModeDBSlow, time.Second, nil); err != nil {
		t.Fatal(err)
	}
	defer lab.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := lab.StoreError(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 250*time.Millisecond {
		t.Fatalf("slow fault ignored cancellation: %v", elapsed)
	}
}

func TestQueueSaturationPausesAndReleasesWorkers(t *testing.T) {
	lab := newLab()
	engine := &fakeEngine{}
	lab.Attach(engine)
	if _, err := lab.Activate(ModeQueueSaturation, time.Second, nil); err != nil {
		t.Fatal(err)
	}
	if _, workersOff, _ := engine.snapshot(); !workersOff {
		t.Fatal("workers were not paused")
	}
	lab.Stop()
	if _, workersOff, _ := engine.snapshot(); workersOff {
		t.Fatal("workers were not resumed")
	}
}

func TestConsumerInterruptionRecoversOnTimer(t *testing.T) {
	lab := newLab()
	engine := &fakeEngine{}
	lab.Attach(engine)
	if _, err := lab.Activate(ModeConsumerInterrupt, time.Second, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, consumerOff := engine.snapshot(); !consumerOff {
		t.Fatal("consumer fetches were not paused")
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, _, consumerOff := engine.snapshot(); !consumerOff {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("consumer was not resumed by the recovery timer")
}

func TestWorkerTerminationIsOneShot(t *testing.T) {
	lab := newLab()
	engine := &fakeEngine{}
	lab.Attach(engine)
	state, err := lab.Activate(ModeWorkerTermination, time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Active {
		t.Fatalf("worker termination should be visible briefly: %+v", state)
	}
	if terminated, _, _ := engine.snapshot(); terminated != 1 {
		t.Fatalf("terminated %d workers, want 1", terminated)
	}
	lab.Stop()
}

func TestRecordOneShot(t *testing.T) {
	lab := newLab()
	state := lab.RecordOneShot(ModeDuplicateDelivery, map[string]any{"event_id": "abc"})
	if state.Active || state.Mode != ModeDuplicateDelivery {
		t.Fatalf("unexpected one-shot state: %+v", state)
	}
	if state.Details["event_id"] != "abc" {
		t.Fatalf("details were not retained: %+v", state.Details)
	}
}

func TestParseMode(t *testing.T) {
	for _, mode := range Modes {
		got, err := ParseMode(string(mode))
		if err != nil || got != mode {
			t.Fatalf("ParseMode(%q) = %q, %v", mode, got, err)
		}
	}
	if _, err := ParseMode("not_a_mode"); !errors.Is(err, ErrInvalidMode) {
		t.Fatalf("expected ErrInvalidMode, got %v", err)
	}
}
