package ingest

import (
	"context"
	"testing"
	"time"

	"github.com/fetachino/atlasstream/internal/broker"
)

type discardPublisher struct{}

func (discardPublisher) Publish(context.Context, string, []byte, broker.PublishOptions) error {
	return nil
}

func BenchmarkIngestPersistPublish(b *testing.B) {
	store := &fakeStore{created: true}
	svc := New(store, discardPublisher{}, nil, nil, "events")
	now := time.Now().UTC()
	input := testInput()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := svc.Ingest(context.Background(), input, now); err != nil {
			b.Fatal(err)
		}
	}
}
