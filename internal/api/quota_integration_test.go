package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/auth"
	"github.com/fetachino/atlasstream/internal/config"
	"github.com/fetachino/atlasstream/internal/ingest"
	"github.com/fetachino/atlasstream/internal/store"
)

func TestIntegrationAPIKeyTenantAndDailyQuota(t *testing.T) {
	databaseURL := os.Getenv("ATLAS_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("ATLAS_TEST_DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	st, err := store.Open(ctx, config.Database{URL: databaseURL, MaxConns: 4, ConnectTimeout: 5 * time.Second}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	suffix := uuid.NewString()[:8]
	tenant := "quota-" + suffix
	source := "quota-itest-" + suffix
	if err := st.EnsureTenant(ctx, tenant, "Quota test "+suffix); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, _ = st.Pool().Exec(cleanup, `DELETE FROM dead_letters WHERE tenant_id = $1`, tenant)
		_, _ = st.Pool().Exec(cleanup, `DELETE FROM events WHERE source = $1`, source)
		_, _ = st.Pool().Exec(cleanup, `DELETE FROM tenants WHERE id = $1`, tenant)
	})

	const tokenA = "atlas_quota_integration_token_a"
	const tokenB = "atlas_quota_integration_token_b"
	authenticator, err := auth.New(auth.ModeAPIKey, []auth.Key{
		{Name: "quota-test-a", Tenant: tenant, SHA256: auth.Hash(tokenA), DailyEventQuota: 1},
		{Name: "quota-test-b", Tenant: tenant, SHA256: auth.Hash(tokenB), DailyEventQuota: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	pub := &apiTestPublisher{}
	svc := ingest.New(st, pub, nil, log, "events")
	handler := New(Deps{
		Config: testAPIConfig(false), Store: st, Ingest: svc, Auth: authenticator, Log: log,
	}).Handler()

	firstID := uuid.NewString()
	first := map[string]any{
		"id": firstID, "type": "road_closure", "source": source, "severity": 3,
		"description": "quota fixture one", "latitude": 47.6062, "longitude": -122.3321,
	}
	body, _ := json.Marshal(first)
	req := httptestNewRequest(http.MethodPost, "/api/v1/events", body)
	req.Header.Set("Authorization", "Bearer "+tokenA)
	rec := serveQuotaRequest(handler, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("first status = %d; body=%s", rec.Code, rec.Body.String())
	}

	second := map[string]any{}
	for k, v := range first {
		second[k] = v
	}
	second["id"] = uuid.NewString()
	second["description"] = "quota fixture two"
	body, _ = json.Marshal(second)
	req = httptestNewRequest(http.MethodPost, "/api/v1/events", body)
	req.Header.Set("Authorization", "Bearer "+tokenA)
	rec = serveQuotaRequest(handler, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second status = %d, want 429; body=%s", rec.Code, rec.Body.String())
	}
	var quotaErr struct {
		Error struct {
			Code    string         `json:"code"`
			Details map[string]any `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &quotaErr); err != nil {
		t.Fatalf("decode quota response: %v; body=%s", err, rec.Body.String())
	}
	if quotaErr.Error.Code != "quota_exceeded" || quotaErr.Error.Details["limit"] != float64(1) {
		t.Fatalf("quota error = %+v", quotaErr.Error)
	}
	if got := rec.Header().Get("Retry-After"); got != "3600" {
		t.Fatalf("Retry-After = %q", got)
	}

	// A second key in the same tenant has its own quota and is unaffected by
	// the first key being at its limit.
	third := map[string]any{}
	for k, v := range first {
		third[k] = v
	}
	third["id"] = uuid.NewString()
	third["description"] = "quota fixture from key b one"
	body, _ = json.Marshal(third)
	req = httptestNewRequest(http.MethodPost, "/api/v1/events", body)
	req.Header.Set("Authorization", "Bearer "+tokenB)
	rec = serveQuotaRequest(handler, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("second key first status = %d; body=%s", rec.Code, rec.Body.String())
	}

	fourth := map[string]any{}
	for k, v := range third {
		fourth[k] = v
	}
	fourth["id"] = uuid.NewString()
	fourth["description"] = "quota fixture from key b two"
	body, _ = json.Marshal(fourth)
	req = httptestNewRequest(http.MethodPost, "/api/v1/events", body)
	req.Header.Set("Authorization", "Bearer "+tokenB)
	rec = serveQuotaRequest(handler, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("second key second status = %d; body=%s", rec.Code, rec.Body.String())
	}

	fifth := map[string]any{}
	for k, v := range third {
		fifth[k] = v
	}
	fifth["id"] = uuid.NewString()
	fifth["description"] = "quota fixture from key b three"
	body, _ = json.Marshal(fifth)
	req = httptestNewRequest(http.MethodPost, "/api/v1/events", body)
	req.Header.Set("Authorization", "Bearer "+tokenB)
	rec = serveQuotaRequest(handler, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second key third status = %d, want 429; body=%s", rec.Code, rec.Body.String())
	}

	// Replaying the first key's original event remains idempotent over quota.
	body, _ = json.Marshal(first)
	req = httptestNewRequest(http.MethodPost, "/api/v1/events", body)
	req.Header.Set("Authorization", "Bearer "+tokenA)
	rec = serveQuotaRequest(handler, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("duplicate over quota status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if pub.count() != 3 {
		t.Fatalf("publisher calls = %d, want 3", pub.count())
	}
}

func httptestNewRequest(method, path string, body []byte) *http.Request {
	req, _ := http.NewRequest(method, path, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	return req
}

func serveQuotaRequest(handler http.Handler, req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}
