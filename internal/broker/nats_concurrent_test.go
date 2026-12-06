package broker

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/config"
)

func TestValidateStreamSubjects(t *testing.T) {
	subjects := []string{"events.raw.>"}
	if err := validateSubjects("ATLAS", subjects, "events.raw.>"); err != nil {
		t.Fatalf("expected matching subject: %v", err)
	}
	if err := validateSubjects("ATLAS", subjects, "events.dlq.>"); err == nil {
		t.Fatal("expected mismatched subject to fail")
	}
}

func TestIntegrationConcurrentStreamCreation(t *testing.T) {
	url := os.Getenv("ATLAS_TEST_NATS_URL")
	if url == "" {
		t.Skip("ATLAS_TEST_NATS_URL is not set")
	}
	suffix := uuid.NewString()[:8]
	cfg := config.NATS{
		URL:           url,
		Stream:        "ATLAS_RACE_EVENTS_" + suffix,
		DLQStream:     "ATLAS_RACE_DLQ_" + suffix,
		SubjectPrefix: "atlasrace." + suffix,
		MaxAge:        time.Hour,
		MaxBytes:      64 << 20,
		Duplicates:    2 * time.Minute,
		ConnectWait:   10 * time.Second,
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		b, err := Connect(ctx, cfg, nil)
		if err != nil {
			return
		}
		_ = b.js.DeleteStream(ctx, cfg.Stream)
		_ = b.js.DeleteStream(ctx, cfg.DLQStream)
		b.Close()
	})

	const replicas = 8
	var wg sync.WaitGroup
	errs := make(chan error, replicas)
	for i := 0; i < replicas; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			conn, err := Connect(ctx, cfg, nil)
			if err != nil {
				errs <- err
				return
			}
			conn.Close()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("concurrent connect: %v", err)
		}
	}
	if t.Failed() {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := Connect(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("connect after race: %v", err)
	}
	defer conn.Close()
	if _, err := conn.js.Stream(ctx, cfg.Stream); err != nil {
		t.Fatalf("events stream missing: %v", err)
	}
	if _, err := conn.js.Stream(ctx, cfg.DLQStream); err != nil {
		t.Fatalf("DLQ stream missing: %v", err)
	}
}
