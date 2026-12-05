// Package failurelab provides a deliberately small, opt-in fault-injection
// surface. It is disabled by default, refuses to start in production, and is
// token-guarded. Faults are scoped to the process running the lab.
package failurelab

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/config"
	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/observability"
)

// Mode identifies one fault scenario.
type Mode string

const (
	ModeDBUnavailable     Mode = "db_unavailable"
	ModeDBSlow            Mode = "db_slow"
	ModeWorkerTermination Mode = "worker_termination"
	ModeQueueSaturation   Mode = "queue_saturation"
	ModeConsumerInterrupt Mode = "consumer_interruption"
	ModeDuplicateDelivery Mode = "duplicate_delivery"
	ModeTrafficSpike      Mode = "traffic_spike"
)

// Modes lists every accepted mode.
var Modes = []Mode{
	ModeDBUnavailable, ModeDBSlow, ModeWorkerTermination, ModeQueueSaturation,
	ModeConsumerInterrupt, ModeDuplicateDelivery, ModeTrafficSpike,
}

// Errors returned by the controller.
var (
	ErrDisabled    = errors.New("failure lab is disabled")
	ErrInvalidMode = errors.New("unknown failure-lab mode")
	ErrUnavailable = errors.New("failure lab: database unavailable")
	ErrNoEngine    = errors.New("failure lab: engine is not attached")
)

// ParseMode validates a request mode.
func ParseMode(raw string) (Mode, error) {
	for _, mode := range Modes {
		if string(mode) == raw {
			return mode, nil
		}
	}
	return "", fmt.Errorf("%w: %q", ErrInvalidMode, raw)
}

// Continuous reports whether a mode stays active for a duration.
func (m Mode) Continuous() bool {
	switch m {
	case ModeDBUnavailable, ModeDBSlow, ModeWorkerTermination, ModeQueueSaturation, ModeConsumerInterrupt:
		return true
	}
	return false
}

// EngineControl is the subset of the processing engine the lab can drive.
type EngineControl interface {
	TerminateWorker() bool
	SetWorkersPaused(bool)
	SetConsumerPaused(bool)
}

// State is the serializable view returned by the admin API.
type State struct {
	Enabled          bool           `json:"enabled"`
	Mode             Mode           `json:"mode,omitempty"`
	Active           bool           `json:"active"`
	StartedAt        *time.Time     `json:"started_at,omitempty"`
	EndsAt           *time.Time     `json:"ends_at,omitempty"`
	RemainingSeconds float64        `json:"remaining_seconds,omitempty"`
	Details          map[string]any `json:"details,omitempty"`
}

// Controller owns the active fault and its timer.
type Controller struct {
	cfg     config.FailureLab
	metrics *observability.Metrics
	log     *slog.Logger

	mu      sync.Mutex
	engine  EngineControl
	mode    Mode
	started time.Time
	ends    time.Time
	details map[string]any
	timer   *time.Timer
	gen     uint64
}

// New builds a controller. A disabled lab accepts no activations.
func New(cfg config.FailureLab, metrics *observability.Metrics, log *slog.Logger) *Controller {
	return &Controller{cfg: cfg, metrics: metrics, log: log}
}

// Enabled reports whether the lab is configured for use.
func (c *Controller) Enabled() bool {
	return c != nil && c.cfg.Enabled && c.cfg.Token != ""
}

// Attach binds the engine used by queue, consumer, and worker faults.
func (c *Controller) Attach(engine EngineControl) {
	c.mu.Lock()
	c.engine = engine
	c.mu.Unlock()
}

// Activate starts a fault. Continuous modes automatically recover after
// duration. One-shot modes finish immediately and return an inactive state.
func (c *Controller) Activate(mode Mode, duration time.Duration, details map[string]any) (State, error) {
	if !c.Enabled() {
		return State{}, ErrDisabled
	}
	if !mode.Continuous() {
		return State{}, fmt.Errorf("%w: %s is a one-shot action", ErrInvalidMode, mode)
	}
	if duration <= 0 {
		duration = 15 * time.Second
	}
	if duration < time.Second {
		duration = time.Second
	}
	if duration > 5*time.Minute {
		duration = 5 * time.Minute
	}

	c.Stop()

	c.mu.Lock()
	engine := c.engine
	c.mu.Unlock()
	if engine == nil && mode != ModeDBUnavailable && mode != ModeDBSlow {
		return State{}, ErrNoEngine
	}
	if mode == ModeWorkerTermination {
		if !engine.TerminateWorker() {
			return State{}, errors.New("failure lab: no worker available to terminate")
		}
	}

	now := time.Now().UTC()
	c.mu.Lock()
	c.gen++
	gen := c.gen
	c.mode = mode
	c.started = now
	c.ends = now.Add(duration)
	c.details = copyDetails(details)
	c.timer = time.AfterFunc(duration, func() { c.expire(gen) })
	c.mu.Unlock()

	if mode == ModeQueueSaturation {
		engine.SetWorkersPaused(true)
	}
	if mode == ModeConsumerInterrupt {
		engine.SetConsumerPaused(true)
	}
	c.observe(mode, true)
	if c.log != nil {
		c.log.Warn("failure lab activated", "mode", mode, "duration", duration.String())
	}
	return c.State(), nil
}

// RecordOneShot stores the outcome of duplicate_delivery or traffic_spike.
func (c *Controller) RecordOneShot(mode Mode, details map[string]any) State {
	if !c.Enabled() {
		return State{}
	}
	c.Stop()
	c.mu.Lock()
	c.gen++
	c.mode = mode
	c.started = time.Now().UTC()
	c.ends = time.Time{}
	c.details = copyDetails(details)
	c.mu.Unlock()
	c.observe(mode, false)
	if c.log != nil {
		c.log.Warn("failure lab one-shot completed", "mode", mode)
	}
	return c.State()
}

// Stop clears the active fault and resumes any paused engine gate.
func (c *Controller) Stop() {
	c.mu.Lock()
	mode := c.mode
	c.gen++
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	c.ends = time.Time{}
	engine := c.engine
	c.mu.Unlock()
	if engine != nil {
		if mode == ModeQueueSaturation {
			engine.SetWorkersPaused(false)
		}
		if mode == ModeConsumerInterrupt {
			engine.SetConsumerPaused(false)
		}
	}
	if mode != "" {
		c.observe(mode, false)
		if c.log != nil {
			c.log.Info("failure lab stopped", "mode", mode)
		}
	}
}

func (c *Controller) expire(gen uint64) {
	c.mu.Lock()
	if gen != c.gen {
		c.mu.Unlock()
		return
	}
	mode := c.mode
	c.ends = time.Now().UTC()
	c.timer = nil
	engine := c.engine
	c.mu.Unlock()
	if engine != nil {
		if mode == ModeQueueSaturation {
			engine.SetWorkersPaused(false)
		}
		if mode == ModeConsumerInterrupt {
			engine.SetConsumerPaused(false)
		}
	}
	c.observe(mode, false)
	if c.log != nil {
		c.log.Info("failure lab recovered", "mode", mode)
	}
}

// State returns a consistent snapshot. Expired faults report inactive even if
// the timer callback has not run yet.
func (c *Controller) State() State {
	if c == nil {
		return State{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	state := State{
		Enabled: c.Enabled(),
		Mode:    c.mode,
		Details: copyDetails(c.details),
	}
	if !c.started.IsZero() {
		started := c.started
		state.StartedAt = &started
	}
	if !c.ends.IsZero() {
		ends := c.ends
		state.EndsAt = &ends
		if ends.After(time.Now()) {
			state.Active = true
			state.RemainingSeconds = time.Until(ends).Seconds()
		}
	}
	return state
}

// DatabaseUnavailable reports the active db_unavailable fault.
func (c *Controller) DatabaseUnavailable() bool {
	return c.activeMode() == ModeDBUnavailable
}

func (c *Controller) activeMode() Mode {
	state := c.State()
	if !state.Active {
		return ""
	}
	return state.Mode
}

const slowDelay = 400 * time.Millisecond

// StoreError injects the configured database fault before a store call.
func (c *Controller) StoreError(ctx context.Context) error {
	switch c.activeMode() {
	case ModeDBUnavailable:
		return ErrUnavailable
	case ModeDBSlow:
		timer := time.NewTimer(slowDelay)
		defer timer.Stop()
		select {
		case <-timer.C:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	default:
		return nil
	}
}

// RequestError applies the API-visible half of database faults.
func (c *Controller) RequestError(ctx context.Context) error {
	return c.StoreError(ctx)
}

func (c *Controller) observe(mode Mode, active bool) {
	if c.metrics == nil {
		return
	}
	if active {
		c.metrics.FailureLabActive.Set(1)
		c.metrics.FailureLabActivations.WithLabelValues(string(mode)).Inc()
	} else {
		c.metrics.FailureLabActive.Set(0)
	}
}

func copyDetails(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// Store wraps the engine's persistence port with the lab's database faults.
type Store struct {
	Inner interface {
		BeginProcessing(ctx context.Context, id uuid.UUID, attempts int) (domain.Event, error)
		CompleteProcessing(ctx context.Context, id uuid.UUID, attempts int) (domain.Enrichment, error)
		FailProcessing(ctx context.Context, id uuid.UUID, attempts int, reason string) error
		RecordDeadLetter(ctx context.Context, dl domain.DeadLetter) error
		ListUnpublished(ctx context.Context, olderThan time.Time, limit int) ([]domain.Event, error)
		MarkPublished(ctx context.Context, id uuid.UUID, at time.Time) error
	}
	Lab *Controller
}

func (s *Store) BeginProcessing(ctx context.Context, id uuid.UUID, attempts int) (domain.Event, error) {
	if err := s.Lab.StoreError(ctx); err != nil {
		return domain.Event{}, err
	}
	return s.Inner.BeginProcessing(ctx, id, attempts)
}

func (s *Store) CompleteProcessing(ctx context.Context, id uuid.UUID, attempts int) (domain.Enrichment, error) {
	if err := s.Lab.StoreError(ctx); err != nil {
		return domain.Enrichment{}, err
	}
	return s.Inner.CompleteProcessing(ctx, id, attempts)
}

func (s *Store) FailProcessing(ctx context.Context, id uuid.UUID, attempts int, reason string) error {
	if err := s.Lab.StoreError(ctx); err != nil {
		return err
	}
	return s.Inner.FailProcessing(ctx, id, attempts, reason)
}

func (s *Store) RecordDeadLetter(ctx context.Context, dl domain.DeadLetter) error {
	if err := s.Lab.StoreError(ctx); err != nil {
		return err
	}
	return s.Inner.RecordDeadLetter(ctx, dl)
}

func (s *Store) ListUnpublished(ctx context.Context, olderThan time.Time, limit int) ([]domain.Event, error) {
	if err := s.Lab.StoreError(ctx); err != nil {
		return nil, err
	}
	return s.Inner.ListUnpublished(ctx, olderThan, limit)
}

func (s *Store) MarkPublished(ctx context.Context, id uuid.UUID, at time.Time) error {
	if err := s.Lab.StoreError(ctx); err != nil {
		return err
	}
	return s.Inner.MarkPublished(ctx, id, at)
}
