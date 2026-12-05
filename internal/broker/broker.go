// Package broker defines the messaging contracts used by the ingestion API,
// the processing engine, and the reconciler. The JetStream implementation is
// in this package; tests use in-memory fakes that satisfy the same interfaces.
package broker

import (
	"context"
	"time"
)

// PublishOptions carries delivery metadata that must survive the broker.
type PublishOptions struct {
	// MsgID enables JetStream server-side deduplication of publishes.
	MsgID string
	// Headers are copied onto the message; trace context is injected
	// automatically by the publisher.
	Headers map[string]string
}

// Publisher publishes raw payloads to a subject.
type Publisher interface {
	Publish(ctx context.Context, subject string, payload []byte, opts PublishOptions) error
}

// Delivery is one message handed to a worker. The message is acknowledged only
// after its effects are durable, which is what makes processing at-least-once.
type Delivery interface {
	Subject() string
	Data() []byte
	Headers() map[string]string
	NumDelivered() uint64
	Ack(ctx context.Context) error
	Nak(ctx context.Context, delay time.Duration) error
	Term(ctx context.Context) error
}

// ConsumerStats is a point-in-time view of consumer backlog.
type ConsumerStats struct {
	Pending    uint64
	AckPending int
}

// Consumer fetches deliveries from a durable pull consumer.
type Consumer interface {
	Fetch(ctx context.Context, batch int, maxWait time.Duration) ([]Delivery, error)
	Stats(ctx context.Context) (ConsumerStats, error)
	Close()
}
