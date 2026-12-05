package broker

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/config"
)

func integrationNATS(t *testing.T) *NATS {
	t.Helper()
	url := os.Getenv("ATLAS_TEST_NATS_URL")
	if url == "" {
		t.Skip("ATLAS_TEST_NATS_URL is not set")
	}
	suffix := uuid.NewString()[:8]
	cfg := config.NATS{
		URL:           url,
		Stream:        "ATLAS_TEST_EVENTS_" + suffix,
		DLQStream:     "ATLAS_TEST_DLQ_" + suffix,
		SubjectPrefix: "atlastest." + suffix,
		MaxAge:        time.Hour,
		MaxBytes:      64 << 20,
		Duplicates:    2 * time.Minute,
		ConnectWait:   5 * time.Second,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b, err := Connect(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("connect integration NATS: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = b.js.DeleteStream(cleanupCtx, cfg.Stream)
		_ = b.js.DeleteStream(cleanupCtx, cfg.DLQStream)
		b.Close()
	})
	return b
}

func TestIntegrationJetStreamDedupeRetryAndAck(t *testing.T) {
	b := integrationNATS(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	consumer, err := b.NewConsumer(ctx, ConsumerOptions{
		Durable:       "atlas-test-processor-" + uuid.NewString()[:8],
		FilterSubject: b.cfg.SubjectPrefix + ".raw.>",
		AckWait:       10 * time.Second,
		MaxAckPending: 10,
	})
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	defer consumer.Close()
	pub := b.Publisher()

	subject := b.cfg.SubjectPrefix + ".raw.road_closure"
	msgID := uuid.NewString()
	if err := pub.Publish(ctx, subject, []byte(`{"id":"one"}`), PublishOptions{MsgID: msgID}); err != nil {
		t.Fatal(err)
	}
	if err := pub.Publish(ctx, subject, []byte(`{"id":"one-again"}`), PublishOptions{MsgID: msgID}); err != nil {
		t.Fatal(err)
	}

	deliveries, err := consumer.Fetch(ctx, 10, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(deliveries) != 1 {
		t.Fatalf("deduplicated fetch returned %d messages, want 1", len(deliveries))
	}
	if string(deliveries[0].Data()) != `{"id":"one"}` {
		t.Fatalf("unexpected first payload: %s", deliveries[0].Data())
	}
	if deliveries[0].NumDelivered() != 1 {
		t.Fatalf("first delivery count = %d", deliveries[0].NumDelivered())
	}
	if err := deliveries[0].Ack(ctx); err != nil {
		t.Fatal(err)
	}

	retryID := uuid.NewString()
	if err := pub.Publish(ctx, subject, []byte(`{"id":"retry"}`), PublishOptions{MsgID: retryID}); err != nil {
		t.Fatal(err)
	}
	deliveries, err = consumer.Fetch(ctx, 1, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(deliveries) != 1 {
		t.Fatalf("retry fetch returned %d messages", len(deliveries))
	}
	if err := deliveries[0].Nak(ctx, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	var redelivered Delivery
	for time.Now().Before(deadline) {
		batch, fetchErr := consumer.Fetch(ctx, 1, time.Second)
		if fetchErr != nil {
			t.Fatal(fetchErr)
		}
		if len(batch) == 1 {
			redelivered = batch[0]
			break
		}
	}
	if redelivered == nil {
		t.Fatal("nacked message was not redelivered")
	}
	if redelivered.NumDelivered() < 2 {
		t.Fatalf("redelivery count = %d, want >= 2", redelivered.NumDelivered())
	}
	if err := redelivered.Ack(ctx); err != nil {
		t.Fatal(err)
	}

	deadline = time.Now().Add(3 * time.Second)
	var stats ConsumerStats
	for time.Now().Before(deadline) {
		stats, err = consumer.Stats(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if stats.Pending == 0 && stats.AckPending == 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if stats.Pending != 0 || stats.AckPending != 0 {
		t.Fatalf("consumer not drained: %+v", stats)
	}
	if _, err := b.js.Stream(ctx, b.cfg.DLQStream); err != nil {
		t.Fatalf("dead-letter stream missing: %v", err)
	}
}
