package connectors

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/fetachino/atlasstream/internal/config"
	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/ingest"
	"github.com/fetachino/atlasstream/internal/observability"
	"github.com/fetachino/atlasstream/internal/store"
)

const nwsFixture = `{
  "features": [
    {
      "id": "https://api.weather.gov/alerts/urn:oid:1",
      "properties": {
        "id": "urn:oid:1", "areaDesc": "King County", "sent": "2026-01-02T03:04:05Z",
        "effective": "2026-01-02T03:10:00Z", "expires": "2026-01-02T06:00:00Z",
        "status": "Actual", "messageType": "Alert", "severity": "Severe",
        "certainty": "Likely", "urgency": "Immediate", "event": "High Wind Warning",
        "headline": "High Wind Warning for King County", "description": "Damaging winds.",
        "instruction": "Secure loose objects.", "senderName": "NWS Seattle"
      },
      "geometry": {"type": "Polygon", "coordinates": [[[-122.36,47.58],[-122.30,47.58],[-122.30,47.63],[-122.36,47.63],[-122.36,47.58]]]}
    },
    {
      "id": "https://api.weather.gov/alerts/urn:oid:2",
      "properties": {
        "id": "urn:oid:2", "areaDesc": "Pierce County", "sent": "2026-01-02T03:05:00Z",
        "effective": "2026-01-02T03:05:00Z", "status": "Actual", "messageType": "Alert",
        "severity": "Minor", "event": "Flood Advisory", "headline": "Flood Advisory for Pierce County"
      },
      "geometry": {"type": "Point", "coordinates": [-122.44, 47.25]}
    },
    {
      "id": "https://api.weather.gov/alerts/urn:oid:3",
      "properties": {"id": "urn:oid:3", "sent": "2026-01-02T03:06:00Z", "status": "Actual", "messageType": "Alert", "severity": "Extreme", "headline": "No geometry alert"},
      "geometry": null
    },
    {
      "id": "https://api.weather.gov/alerts/urn:oid:4",
      "properties": {"id": "urn:oid:4", "sent": "2026-01-02T03:07:00Z", "status": "Test", "messageType": "Test", "severity": "Extreme", "headline": "Test alert"},
      "geometry": {"type": "Point", "coordinates": [-122.33, 47.60]}
    }
  ]
}`

func TestParseNWSAlerts(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	inputs, err := ParseNWSAlerts([]byte(nwsFixture), now)
	if err != nil {
		t.Fatal(err)
	}
	if len(inputs) != 2 {
		t.Fatalf("inputs = %d, want 2", len(inputs))
	}
	first := inputs[0]
	if first.Type != string(domain.TypeSevereWeather) || first.Source != "nws" {
		t.Fatalf("first identity = %+v", first)
	}
	if first.Severity != 4 {
		t.Fatalf("first severity = %d, want 4", first.Severity)
	}
	if first.Latitude < 47.60 || first.Latitude > 47.61 || first.Longitude < -122.34 || first.Longitude > -122.32 {
		t.Fatalf("first center = (%f,%f)", first.Latitude, first.Longitude)
	}
	if first.OccurredAt == nil || !first.OccurredAt.Equal(time.Date(2026, 1, 2, 3, 10, 0, 0, time.UTC)) {
		t.Fatalf("first occurred = %v", first.OccurredAt)
	}
	if first.Attributes["alert_id"] == nil {
		t.Fatal("alert_id attribute missing")
	}
	if inputs[1].Severity != 2 {
		t.Fatalf("second severity = %d, want 2", inputs[1].Severity)
	}
	again, err := ParseNWSAlerts([]byte(nwsFixture), now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if first.ID != again[0].ID {
		t.Fatalf("alert ID changed between polls: %s != %s", first.ID, again[0].ID)
	}
}

func TestNWSFetchBuildsQueryAndHeaders(t *testing.T) {
	var gotQuery, gotUA, gotAccept string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		gotUA = r.Header.Get("User-Agent")
		gotAccept = r.Header.Get("Accept")
		w.Header().Set("Content-Type", "application/geo+json")
		_, _ = io.WriteString(w, nwsFixture)
	}))
	defer srv.Close()

	client := &NWSClient{
		URL:       srv.URL,
		Area:      "WA",
		UserAgent: "atlasstream-test",
		HTTP:      srv.Client(),
		Now:       func() time.Time { return time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC) },
	}
	inputs, err := client.Fetch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(inputs) != 2 {
		t.Fatalf("inputs = %d, want 2", len(inputs))
	}
	for _, part := range []string{"area=WA", "status=actual", "message_type=alert"} {
		if !strings.Contains(gotQuery, part) {
			t.Fatalf("query %q missing %q", gotQuery, part)
		}
	}
	if gotUA != "atlasstream-test" || gotAccept != "application/geo+json" {
		t.Fatalf("headers UA=%q Accept=%q", gotUA, gotAccept)
	}
}

type fakeIngester struct {
	tenant string
	calls  int
}

func (f *fakeIngester) Ingest(ctx context.Context, input domain.CreateEventInput, _ time.Time) (ingest.Result, error) {
	f.calls++
	f.tenant = store.TenantFromContext(ctx)
	return ingest.Result{Event: domain.Event{ID: mustUUID(input.ID)}, Created: true}, nil
}

func mustUUID(value string) (id uuid.UUID) {
	parsed, err := uuid.Parse(value)
	if err != nil {
		panic(err)
	}
	return parsed
}

type fakeTenantStore struct{ calls int }

func (f *fakeTenantStore) EnsureTenant(context.Context, string, string) error {
	f.calls++
	return nil
}

func TestRunnerScopesIngestToTenant(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, nwsFixture)
	}))
	defer srv.Close()
	metrics := observability.NewMetrics("test")
	ing := &fakeIngester{}
	st := &fakeTenantStore{}
	cfg := config.NWSConnector{Enabled: true, URL: srv.URL, Area: "WA", Tenant: "seattle", Timeout: time.Second, Interval: time.Minute}
	client := &NWSClient{URL: srv.URL, Area: "WA", UserAgent: "test", HTTP: srv.Client(), Now: time.Now}
	runner := NewRunner(cfg, client, ing, st, metrics, slog.New(slog.NewTextHandler(io.Discard, nil)))
	runner.poll(context.Background())
	if st.calls != 1 || ing.calls != 2 {
		t.Fatalf("tenant calls=%d ingest calls=%d, want 1/2", st.calls, ing.calls)
	}
	if ing.tenant != "seattle" {
		t.Fatalf("ingest tenant = %q, want seattle", ing.tenant)
	}
	if got := testutil.ToFloat64(metrics.ConnectorEvents.WithLabelValues("nws", "created")); got != 2 {
		t.Fatalf("created metric = %v, want 2", got)
	}
}
