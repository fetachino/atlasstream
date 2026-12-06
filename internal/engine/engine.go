// Package engine runs the AtlasStream processing pipeline: a bounded queue, a
// supervised worker pool, retries with backoff, dead-lettering, and an
// outbox-style reconciler that republishes events the API could not publish.
package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/broker"
	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/observability"
)

// Store is the persistence subset the engine needs.
// Lease elects one replica for a periodic background job.
type Lease interface {
	TryAdvisoryLock(ctx context.Context, key int64) (release func(), acquired bool, err error)
}

type Store interface {
	BeginProcessing(ctx context.Context, id uuid.UUID, attempts int) (domain.Event, error)
	CompleteProcessing(ctx context.Context, id uuid.UUID, attempts int) (domain.Enrichment, error)
	FailProcessing(ctx context.Context, id uuid.UUID, attempts int, reason string) error
	RecordDeadLetter(ctx context.Context, dl domain.DeadLetter) error
	ListUnpublished(ctx context.Context, olderThan time.Time, limit int) ([]domain.Event, error)
	MarkPublished(ctx context.Context, id uuid.UUID, at time.Time) error
}

// Config controls the worker pool and retry policy.
type Config struct {
	Workers            int
	QueueDepth         int
	ProcessTimeout     time.Duration
	MaxAttempts        int
	RetryBase          time.Duration
	RetryMax           time.Duration
	WorkerRestartDelay time.Duration
	FetchBatch         int
	FetchWait          time.Duration
	ReconcileInterval  time.Duration
	StalePublishAfter  time.Duration
	SubjectPrefix      string
}

var errWorkerTerminated = errors.New("worker terminated by failure injection")

type interruptHandle struct {
	ch   chan struct{}
	once sync.Once
}

// pauseGate suspends work until Resume is called or the context is canceled.
// It is used by the failure lab to simulate queue saturation and consumer
// interruption without stopping the process.
type pauseGate struct {
	mu     sync.Mutex
	paused bool
	notify chan struct{}
}

func newPauseGate() pauseGate {
	return pauseGate{notify: make(chan struct{})}
}

func (g *pauseGate) Set(paused bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.paused == paused {
		return
	}
	g.paused = paused
	if paused {
		g.notify = make(chan struct{})
		return
	}
	close(g.notify)
}

func (g *pauseGate) Wait(ctx context.Context) {
	g.mu.Lock()
	paused, notify := g.paused, g.notify
	g.mu.Unlock()
	if !paused {
		return
	}
	select {
	case <-notify:
	case <-ctx.Done():
	}
}

// Engine owns the worker pool and the consumer fetch loop.
type Engine struct {
	cfg      Config
	store    Store
	consumer broker.Consumer
	pub      broker.Publisher
	metrics  *observability.Metrics
	log      *slog.Logger
	lease    Lease
	leaseKey int64

	queue     chan broker.Delivery
	space     chan struct{}
	stopCh    chan struct{}
	fetchDone chan struct{}

	runCtx      context.Context
	cancel      context.CancelFunc
	fetchCtx    context.Context
	fetchCancel context.CancelFunc

	wg           sync.WaitGroup
	mu           sync.Mutex
	interrupts   map[int]*interruptHandle
	nextWorker   int
	workerGate   pauseGate
	fetchGate    pauseGate
	started      bool
	shutdownOnce sync.Once
}

// SetLease enables leader election for the reconciler. Without a lease, the
// engine assumes it is the only replica, which keeps tests and local dev simple.
func (e *Engine) SetLease(lease Lease, key int64) {
	e.lease = lease
	e.leaseKey = key
}

// New builds an engine. Zero values are replaced with safe defaults.
func New(cfg Config, store Store, consumer broker.Consumer, pub broker.Publisher, metrics *observability.Metrics, log *slog.Logger) *Engine {
	if cfg.Workers <= 0 {
		cfg.Workers = 4
	}
	if cfg.QueueDepth <= 0 {
		cfg.QueueDepth = 64
	}
	if cfg.ProcessTimeout <= 0 {
		cfg.ProcessTimeout = 15 * time.Second
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 5
	}
	if cfg.RetryBase <= 0 {
		cfg.RetryBase = 500 * time.Millisecond
	}
	if cfg.RetryMax <= 0 {
		cfg.RetryMax = 30 * time.Second
	}
	if cfg.WorkerRestartDelay <= 0 {
		cfg.WorkerRestartDelay = 250 * time.Millisecond
	}
	if cfg.FetchBatch <= 0 {
		cfg.FetchBatch = 32
	}
	if cfg.FetchWait <= 0 {
		cfg.FetchWait = 2 * time.Second
	}
	if cfg.ReconcileInterval <= 0 {
		cfg.ReconcileInterval = 30 * time.Second
	}
	if cfg.StalePublishAfter <= 0 {
		cfg.StalePublishAfter = 10 * time.Second
	}
	if cfg.SubjectPrefix == "" {
		cfg.SubjectPrefix = "events"
	}
	return &Engine{
		cfg:        cfg,
		store:      store,
		consumer:   consumer,
		pub:        pub,
		metrics:    metrics,
		log:        log,
		queue:      make(chan broker.Delivery, cfg.QueueDepth),
		space:      make(chan struct{}, 1),
		stopCh:     make(chan struct{}),
		fetchDone:  make(chan struct{}),
		interrupts: make(map[int]*interruptHandle),
		workerGate: newPauseGate(),
		fetchGate:  newPauseGate(),
	}
}

// Start launches the fetch loop, the supervisors, and the backlog reporter.
func (e *Engine) Start(ctx context.Context) error {
	e.mu.Lock()
	if e.started {
		e.mu.Unlock()
		return errors.New("engine already started")
	}
	e.started = true
	e.runCtx, e.cancel = context.WithCancel(ctx)
	e.fetchCtx, e.fetchCancel = context.WithCancel(e.runCtx)
	e.mu.Unlock()

	if e.metrics != nil {
		e.metrics.WorkerTotal.Set(float64(e.cfg.Workers))
	}
	e.wg.Add(1)
	go e.fetchLoop()
	for i := 0; i < e.cfg.Workers; i++ {
		e.wg.Add(1)
		go e.supervise(i)
	}
	e.wg.Add(1)
	go e.reportLoop()
	return nil
}

// Shutdown stops fetching, lets workers drain the queue and finish in-flight
// events, then returns. If ctx expires first, buffered deliveries are nacked so
// JetStream can redeliver them to the next process.
func (e *Engine) Shutdown(ctx context.Context) error {
	e.mu.Lock()
	started := e.started
	e.mu.Unlock()
	if !started {
		return nil
	}
	e.shutdownOnce.Do(func() {
		e.fetchCancel()
		<-e.fetchDone
		close(e.stopCh)
	})
	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		e.cancel()
		e.nakQueued()
		return fmt.Errorf("engine shutdown: %w", ctx.Err())
	}
}

func (e *Engine) fetchLoop() {
	defer e.wg.Done()
	defer close(e.fetchDone)
	backoff := 250 * time.Millisecond
	for {
		e.fetchGate.Wait(e.fetchCtx)
		if e.fetchCtx.Err() != nil {
			return
		}
		free := cap(e.queue) - len(e.queue)
		if free <= 0 {
			select {
			case <-e.space:
			case <-e.fetchCtx.Done():
				return
			}
			continue
		}
		batch := e.cfg.FetchBatch
		if batch > free {
			batch = free
		}
		deliveries, err := e.consumer.Fetch(e.fetchCtx, batch, e.cfg.FetchWait)
		if err != nil {
			if e.fetchCtx.Err() != nil {
				return
			}
			if e.log != nil {
				e.log.Warn("jetstream fetch failed", "error", err.Error(), "retry_in", backoff.String())
			}
			select {
			case <-time.After(backoff):
			case <-e.fetchCtx.Done():
				return
			}
			if backoff < 5*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = 250 * time.Millisecond
		for _, delivery := range deliveries {
			select {
			case e.queue <- delivery:
				if e.metrics != nil {
					e.metrics.QueueDepth.Set(float64(len(e.queue)))
				}
			case <-e.fetchCtx.Done():
				_ = delivery.Nak(context.Background(), 0)
				return
			}
		}
	}
}

func (e *Engine) supervise(id int) {
	defer e.wg.Done()
	for {
		handle := &interruptHandle{ch: make(chan struct{})}
		e.mu.Lock()
		e.interrupts[id] = handle
		e.mu.Unlock()

		err := e.work(handle)
		if err == nil {
			return
		}
		if e.runCtx.Err() != nil || e.stopping() {
			return
		}
		if e.metrics != nil {
			e.metrics.WorkerRestarts.Inc()
		}
		if e.log != nil {
			e.log.Warn("worker terminated; restarting", "worker", id, "error", err.Error())
		}
		select {
		case <-time.After(e.cfg.WorkerRestartDelay):
		case <-e.runCtx.Done():
			return
		}
	}
}

func (e *Engine) work(handle *interruptHandle) error {
	for {
		select {
		case <-e.runCtx.Done():
			return nil
		case <-e.stopCh:
			select {
			case delivery := <-e.queue:
				e.signalSpace()
				e.process(delivery)
				continue
			default:
				return nil
			}
		case <-handle.ch:
			return errWorkerTerminated
		case delivery := <-e.queue:
			e.signalSpace()
			e.workerGate.Wait(e.runCtx)
			e.process(delivery)
		}
	}
}

func (e *Engine) signalSpace() {
	select {
	case e.space <- struct{}{}:
	default:
	}
}

func (e *Engine) stopping() bool {
	select {
	case <-e.stopCh:
		return true
	default:
		return false
	}
}

func (e *Engine) process(delivery broker.Delivery) {
	if e.runCtx.Err() != nil {
		_ = delivery.Nak(context.Background(), 0)
		return
	}
	if e.metrics != nil {
		e.metrics.WorkerBusy.Inc()
		e.metrics.InFlight.Inc()
		e.metrics.QueueDepth.Set(float64(len(e.queue)))
	}
	defer func() {
		if e.metrics != nil {
			e.metrics.WorkerBusy.Dec()
			e.metrics.InFlight.Dec()
		}
	}()
	e.processDelivery(delivery)
}

func (e *Engine) nakQueued() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for {
		select {
		case delivery := <-e.queue:
			_ = delivery.Nak(ctx, 0)
		case <-ctx.Done():
			return
		default:
			return
		}
	}
}

// SetWorkersPaused suspends the worker pool without stopping intake. Fetch
// continues until the in-process queue fills, which is how the failure lab
// demonstrates backpressure.
func (e *Engine) SetWorkersPaused(paused bool) {
	if e.metrics != nil {
		if paused {
			e.metrics.WorkersPaused.Set(1)
		} else {
			e.metrics.WorkersPaused.Set(0)
		}
	}
	e.workerGate.Set(paused)
}

// SetConsumerPaused suspends JetStream fetches. Messages remain pending in the
// durable consumer and are delivered after recovery.
func (e *Engine) SetConsumerPaused(paused bool) {
	if e.metrics != nil {
		if paused {
			e.metrics.ConsumerFetchesDisabled.Set(1)
		} else {
			e.metrics.ConsumerFetchesDisabled.Set(0)
		}
	}
	e.fetchGate.Set(paused)
}

// TerminateWorker kills one worker goroutine to exercise supervision. It
// returns false when no worker is available. Used only by the failure lab.
func (e *Engine) TerminateWorker() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for i := 0; i < e.cfg.Workers; i++ {
		id := (e.nextWorker + i) % e.cfg.Workers
		handle, ok := e.interrupts[id]
		if !ok {
			continue
		}
		handle.once.Do(func() { close(handle.ch) })
		e.nextWorker = (id + 1) % e.cfg.Workers
		return true
	}
	return false
}

// ReportInterval is how often consumer backlog is sampled.
const ReportInterval = 5 * time.Second

func (e *Engine) reportLoop() {
	defer e.wg.Done()
	ticker := time.NewTicker(ReportInterval)
	defer ticker.Stop()
	for {
		select {
		case <-e.runCtx.Done():
			return
		case <-e.stopCh:
			return
		case <-ticker.C:
			stats, err := e.consumer.Stats(e.runCtx)
			if err != nil {
				if e.log != nil && e.runCtx.Err() == nil {
					e.log.Debug("consumer stats failed", "error", err.Error())
				}
				continue
			}
			if e.metrics != nil {
				e.metrics.JSStreamPending.Set(float64(stats.Pending))
				e.metrics.JSAckPending.Set(float64(stats.AckPending))
			}
		}
	}
}
