// Package retention deletes expired terminal events and dead letters in
// bounded batches. It is safe to run on every worker replica because a
// PostgreSQL advisory lock elects one active cleaner per tick.
package retention

import (
	"context"
	"log/slog"
	"time"

	"github.com/fetachino/atlasstream/internal/config"
	"github.com/fetachino/atlasstream/internal/observability"
	"github.com/fetachino/atlasstream/internal/store"
)

// Store is the persistence surface used by the retention job.
type Store interface {
	ApplyRetention(ctx context.Context, eventCutoff, deadLetterCutoff time.Time, batch int) (store.RetentionResult, error)
	TryAdvisoryLock(ctx context.Context, key int64) (func(), bool, error)
}

// Runner executes retention on an interval.
type Runner struct {
	cfg     config.Retention
	store   Store
	metrics *observability.Metrics
	log     *slog.Logger
	now     func() time.Time
}

// New builds a retention runner.
func New(cfg config.Retention, st Store, metrics *observability.Metrics, log *slog.Logger) *Runner {
	return &Runner{cfg: cfg, store: st, metrics: metrics, log: log, now: time.Now}
}

// Run blocks until ctx is canceled. The first pass runs immediately so a
// restart does not wait a full interval before reclaiming space.
func (r *Runner) Run(ctx context.Context) {
	if !r.cfg.Enabled {
		return
	}
	r.once(ctx)
	ticker := time.NewTicker(r.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.once(ctx)
		}
	}
}

func (r *Runner) once(ctx context.Context) {
	release, acquired, err := r.store.TryAdvisoryLock(ctx, store.RetentionLockKey)
	if err != nil {
		r.log.Warn("retention leader election failed", "error", err.Error())
		return
	}
	if !acquired {
		return
	}
	defer release()

	now := r.now().UTC()
	eventCutoff := now.Add(-r.cfg.EventMaxAge)
	deadCutoff := now.Add(-r.cfg.DeadLetterMaxAge)
	var total store.RetentionResult
	for {
		result, err := r.store.ApplyRetention(ctx, eventCutoff, deadCutoff, r.cfg.BatchSize)
		if err != nil {
			r.log.Warn("retention pass failed", "error", err.Error())
			return
		}
		total.Events += result.Events
		total.DeadLetters += result.DeadLetters
		if result.Events < int64(r.cfg.BatchSize) && result.DeadLetters < int64(r.cfg.BatchSize) {
			break
		}
		if ctx.Err() != nil {
			return
		}
	}
	if total.Events > 0 || total.DeadLetters > 0 {
		if r.metrics != nil {
			r.metrics.RetentionDeleted.WithLabelValues("events").Add(float64(total.Events))
			r.metrics.RetentionDeleted.WithLabelValues("dead_letters").Add(float64(total.DeadLetters))
		}
		r.log.Info("retention pass completed", "events", total.Events, "dead_letters", total.DeadLetters)
	}
}
