package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/fetachino/atlasstream/internal/domain"
)

func TestPercentile(t *testing.T) {
	if got := percentile(nil, 0.95); got != 0 {
		t.Fatalf("empty percentile = %v", got)
	}
	values := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 30 * time.Millisecond}
	cases := map[float64]float64{0: 10, 0.5: 20, 1: 30}
	for q, want := range cases {
		if got := percentile(values, q); got != want {
			t.Fatalf("percentile(%v) = %v, want %v", q, got, want)
		}
	}
}

func TestBuildReportCountsOutcomes(t *testing.T) {
	c := newCollector()
	c.add(sample{status: http.StatusAccepted, latency: 5 * time.Millisecond})
	c.add(sample{status: http.StatusAccepted, latency: 15 * time.Millisecond})
	c.add(sample{status: http.StatusOK, latency: 25 * time.Millisecond})
	c.add(sample{status: http.StatusTooManyRequests, latency: 35 * time.Millisecond})
	c.add(sample{err: context.DeadlineExceeded, latency: 45 * time.Millisecond})
	r := buildReport("http://example", "src", 6, 2*time.Second, c)
	if r.Completed != 5 || r.Created != 2 || r.Duplicates != 1 || r.Failed != 2 || r.TransportErrs != 1 {
		t.Fatalf("unexpected report: %+v", r)
	}
	if r.Statuses["202"] != 2 || r.Statuses["429"] != 1 {
		t.Fatalf("status counts = %v", r.Statuses)
	}
	if r.Throughput != 2.5 {
		t.Fatalf("throughput = %v", r.Throughput)
	}
}

func TestSendOneMatchesAPIContract(t *testing.T) {
	var got domain.CreateEventInput
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/events" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("content type = %q", r.Header.Get("Content-Type"))
		}
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("authorization = %q", r.Header.Get("Authorization"))
		}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode body: %v", err)
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"data":{}}`))
	}))
	defer server.Close()

	client := &http.Client{Timeout: 2 * time.Second}
	result := sendOne(context.Background(), client, server.URL, "loadgen-test", "test-key", job{
		index:       3,
		eventType:   domain.TypeTransitDelay,
		severity:    4,
		description: "Fixture delay",
		latitude:    47.6,
		longitude:   -122.3,
	})
	if result.err != nil || result.status != http.StatusAccepted {
		t.Fatalf("sendOne = %+v", result)
	}
	if got.ID == "" || got.Type != "transit_delay" || got.Source != "loadgen-test" || got.Severity != 4 {
		t.Fatalf("unexpected payload: %+v", got)
	}
	if got.Description != "Fixture delay #4" {
		t.Fatalf("description = %q", got.Description)
	}
}
