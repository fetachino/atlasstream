package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/fetachino/atlasstream/internal/broker"
	"github.com/fetachino/atlasstream/internal/domain"
)

// RunReconciler periodically republishes events that were stored but never
// confirmed as published. It is the outbox-lite half of the durability story:
// ingestion never depends on the broker being available.
func (e *Engine) RunReconciler(ctx context.Context) {
	// Publish any backlog immediately after a restart; the periodic pass then
	// handles ingestion that raced with the broker.
	e.reconcile(ctx)
	ticker := time.NewTicker(e.cfg.ReconcileInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.stopCh:
			return
		case <-ticker.C:
			e.reconcile(ctx)
		}
	}
}

func (e *Engine) reconcile(ctx context.Context) {
	if e.lease != nil {
		release, acquired, err := e.lease.TryAdvisoryLock(ctx, e.leaseKey)
		if err != nil {
			if e.log != nil {
				e.log.Warn("reconciler leader election failed", "error", err.Error())
			}
			return
		}
		if !acquired {
			return
		}
		defer release()
	}
	staleBefore := time.Now().Add(-e.cfg.StalePublishAfter)
	events, err := e.store.ListUnpublished(ctx, staleBefore, 100)
	if err != nil {
		if e.log != nil {
			e.log.Warn("reconciler query failed", "error", err.Error())
		}
		return
	}
	for _, event := range events {
		if ctx.Err() != nil {
			return
		}
		payload, err := json.Marshal(event)
		if err != nil {
			continue
		}
		subject := domain.RawEventSubject(e.cfg.SubjectPrefix, event.Type)
		err = e.pub.Publish(ctx, subject, payload, broker.PublishOptions{
			MsgID: event.ID.String(),
			Headers: map[string]string{
				"event_type":     string(event.Type),
				"schema_version": "1",
				"reconciled":     "true",
			},
		})
		if err != nil {
			if e.log != nil {
				e.log.Warn("reconciler publish failed", "event_id", event.ID.String(), "error", err.Error())
			}
			continue
		}
		if err := e.store.MarkPublished(ctx, event.ID, time.Now()); err != nil {
			if e.log != nil {
				e.log.Warn("reconciler published marker failed", "event_id", event.ID.String(), "error", err.Error())
			}
			continue
		}
		if e.metrics != nil {
			e.metrics.Reconciled.Inc()
		}
	}
	if len(events) > 0 && e.log != nil {
		e.log.Info("reconciler republished events", "count", len(events))
	}
}

// ReconcileNow runs one reconciliation pass. The failure lab uses it to make
// recovery observable without waiting for the next tick.
func (e *Engine) ReconcileNow(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return fmt.Errorf("reconcile: %w", ctx.Err())
	default:
	}
	e.reconcile(ctx)
	return nil
}
