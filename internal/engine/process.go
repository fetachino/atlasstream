package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/fetachino/atlasstream/internal/broker"
	"github.com/fetachino/atlasstream/internal/domain"
)

// processDelivery runs one delivery to completion. The message is acknowledged
// only after the enrichment transaction commits, which is the ack-after-persist
// contract the pipeline promises.
func (e *Engine) processDelivery(delivery broker.Delivery) {
	start := time.Now()
	ctx := otel.GetTextMapPropagator().Extract(context.Background(), propagation.MapCarrier(delivery.Headers()))
	ctx, span := otel.Tracer("atlasstream/engine").Start(ctx, "process_event",
		trace.WithAttributes(
			attribute.String("messaging.system", "nats"),
			attribute.String("messaging.destination", delivery.Subject()),
		))
	defer span.End()

	attempts := int(delivery.NumDelivered())
	if attempts < 1 {
		attempts = 1
	}

	var event domain.Event
	if err := json.Unmarshal(delivery.Data(), &event); err != nil {
		span.SetAttributes(attribute.String("atlas.dead_letter_reason", "invalid_payload"))
		e.deadLetter(ctx, delivery, event, attempts, "invalid_payload", false)
		return
	}
	span.SetAttributes(
		attribute.String("atlas.event_id", event.ID.String()),
		attribute.String("atlas.event_type", string(event.Type)),
		attribute.Int("atlas.attempt", attempts),
	)
	if err := domain.ValidateEvent(event); err != nil {
		span.SetAttributes(attribute.String("atlas.dead_letter_reason", "invalid_event"))
		e.deadLetter(ctx, delivery, event, attempts, "invalid_event: "+err.Error(), false)
		return
	}

	processCtx, cancel := context.WithTimeout(context.WithoutCancel(e.runCtx), e.cfg.ProcessTimeout)
	defer cancel()

	claimed, err := e.store.BeginProcessing(processCtx, event.ID, attempts)
	switch {
	case err == nil:
	case errors.Is(err, domain.ErrAlreadyProcessed):
		// A duplicate or replay of an event that already reached a terminal
		// state is safe to acknowledge.
		e.ack(ctx, delivery)
		return
	case errors.Is(err, domain.ErrNotFound):
		e.deadLetter(ctx, delivery, event, attempts, "event_not_found", false)
		return
	default:
		e.fail(ctx, delivery, event, attempts, err)
		return
	}

	if _, err := e.store.CompleteProcessing(processCtx, event.ID, attempts); err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			e.deadLetter(ctx, delivery, event, attempts, "event_not_found", false)
			return
		}
		e.fail(ctx, delivery, claimed, attempts, err)
		return
	}

	if e.metrics != nil {
		e.metrics.EventsProcessed.WithLabelValues(typeLabel(claimed.Type)).Inc()
		e.metrics.ProcessingSeconds.WithLabelValues(typeLabel(claimed.Type)).Observe(time.Since(start).Seconds())
		if !claimed.ReceivedAt.IsZero() {
			e.metrics.EndToEndSeconds.Observe(time.Since(claimed.ReceivedAt).Seconds())
		}
	}
	e.ack(ctx, delivery)
}

func (e *Engine) fail(ctx context.Context, delivery broker.Delivery, event domain.Event, attempts int, cause error) {
	class := classify(cause)
	label := typeLabel(event.Type)
	if e.metrics != nil {
		e.metrics.EventsFailed.WithLabelValues(label, class).Inc()
	}
	if e.log != nil {
		e.log.Warn("event processing failed",
			"event_id", event.ID.String(),
			"event_type", string(event.Type),
			"attempt", attempts,
			"class", class,
			"error", cause.Error(),
		)
	}
	if class == "validation" || attempts >= e.cfg.MaxAttempts {
		e.deadLetter(ctx, delivery, event, attempts, describe(cause), true)
		return
	}
	if err := e.store.FailProcessing(ctx, event.ID, attempts, describe(cause)); err != nil && e.log != nil {
		e.log.Warn("record processing failure failed", "event_id", event.ID.String(), "error", err.Error())
	}
	delay := e.backoff(attempts)
	if err := delivery.Nak(ctx, delay); err != nil {
		if e.log != nil {
			e.log.Warn("nak failed", "event_id", event.ID.String(), "error", err.Error())
		}
		return
	}
	if e.metrics != nil {
		e.metrics.EventsRetried.WithLabelValues(label).Inc()
	}
}

// deadLetter publishes a structured dead-letter message, records it, and
// acknowledges the original delivery. The event ID is used as the JetStream
// message ID so repeated attempts cannot create duplicate dead letters.
func (e *Engine) deadLetter(ctx context.Context, delivery broker.Delivery, event domain.Event, attempts int, reason string, record bool) {
	payload := delivery.Data()
	if !json.Valid(payload) {
		// Preserve malformed bytes inside a valid JSON string so the dead letter
		// itself remains publishable and inspectable.
		payload = json.RawMessage(strconv.Quote(string(payload)))
	}
	dl := domain.DeadLetter{
		EventID:  event.ID,
		Subject:  delivery.Subject(),
		Reason:   describeReason(reason),
		Attempts: attempts,
		Payload:  append(json.RawMessage(nil), payload...),
		FailedAt: time.Now().UTC(),
	}
	body, err := json.Marshal(dl)
	if err != nil {
		if e.log != nil {
			e.log.Error("encode dead letter failed", "event_id", event.ID.String(), "error", err.Error())
		}
		_ = delivery.Term(context.Background())
		return
	}
	subject := e.cfg.SubjectPrefix + ".dlq.invalid"
	if event.Type.Valid() {
		subject = domain.DeadLetterEventSubject(e.cfg.SubjectPrefix, event.Type)
	}
	err = e.pub.Publish(ctx, subject, body, broker.PublishOptions{
		MsgID: deadLetterID(event.ID, attempts),
		Headers: map[string]string{
			"event_type": string(event.Type),
			"reason":     dl.Reason,
		},
	})
	if err != nil {
		if e.log != nil {
			e.log.Error("dead letter publish failed; scheduling retry", "event_id", event.ID.String(), "error", err.Error())
		}
		_ = delivery.Nak(ctx, e.backoff(attempts))
		return
	}
	if record && event.ID != uuid.Nil {
		if err := e.store.RecordDeadLetter(ctx, dl); err != nil {
			if e.log != nil {
				e.log.Error("record dead letter failed; scheduling retry", "event_id", event.ID.String(), "error", err.Error())
			}
			_ = delivery.Nak(ctx, e.backoff(attempts))
			return
		}
	}
	if e.metrics != nil {
		e.metrics.EventsDead.WithLabelValues(typeLabel(event.Type)).Inc()
	}
	e.ack(ctx, delivery)
}

func (e *Engine) ack(ctx context.Context, delivery broker.Delivery) {
	if err := delivery.Ack(ctx); err != nil && e.log != nil {
		e.log.Warn("ack failed", "subject", delivery.Subject(), "error", err.Error())
	}
}

func (e *Engine) backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := e.cfg.RetryBase
	for i := 1; i < attempt && delay < e.cfg.RetryMax; i++ {
		delay *= 2
	}
	if delay > e.cfg.RetryMax {
		delay = e.cfg.RetryMax
	}
	half := delay / 2
	if half <= 0 {
		return delay
	}
	return half + time.Duration(rand.Int64N(int64(half)+1))
}

func classify(err error) string {
	if err == nil {
		return "none"
	}
	var validation *domain.ValidationError
	if errors.As(err, &validation) {
		return "validation"
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "storage"
	}
}

func typeLabel(t domain.EventType) string {
	if t.Valid() {
		return string(t)
	}
	return "unknown"
}

func describe(err error) string {
	if err == nil {
		return "unknown error"
	}
	return describeReason(err.Error())
}

func describeReason(reason string) string {
	reason = strings.TrimSpace(reason)
	const max = 500
	if len(reason) > max {
		reason = reason[:max]
	}
	return reason
}

func deadLetterID(id uuid.UUID, attempt int) string {
	if id == uuid.Nil {
		return fmt.Sprintf("dlq-invalid-%d", attempt)
	}
	return id.String()
}
