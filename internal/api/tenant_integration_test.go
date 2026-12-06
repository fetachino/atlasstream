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
	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/ingest"
	"github.com/fetachino/atlasstream/internal/store"
)

func apiKeyRequest(t *testing.T, h http.Handler, method, path, token string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req := httptest.NewRequest(method, path, reader)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestIntegrationTenantIsolation(t *testing.T) {
	databaseURL := os.Getenv("ATLAS_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("ATLAS_TEST_DATABASE_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	st, err := store.Open(ctx, config.Database{
		URL:            databaseURL,
		MaxConns:       4,
		MinConns:       0,
		ConnectTimeout: 5 * time.Second,
	}, nil, nil)
	if err != nil {
		t.Fatalf("open integration database: %v", err)
	}
	t.Cleanup(st.Close)
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate integration database: %v", err)
	}

	suffix := uuid.NewString()[:8]
	tenantA := "tenant-a-" + suffix
	tenantB := "tenant-b-" + suffix
	sourceA := "tenant-itest-a-" + suffix
	sourceB := "tenant-itest-b-" + suffix
	for _, tenant := range []string{tenantA, tenantB} {
		if err := st.EnsureTenant(ctx, tenant, tenant); err != nil {
			t.Fatalf("ensure tenant %s: %v", tenant, err)
		}
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, _ = st.Pool().Exec(cleanupCtx, "DELETE FROM dead_letters WHERE tenant_id IN ($1, $2)", tenantA, tenantB)
		_, _ = st.Pool().Exec(cleanupCtx, "DELETE FROM events WHERE tenant_id IN ($1, $2)", tenantA, tenantB)
		_, _ = st.Pool().Exec(cleanupCtx, "DELETE FROM tenants WHERE id IN ($1, $2)", tenantA, tenantB)
	})

	tokenA := "atlas_tenant_a_" + suffix
	tokenB := "atlas_tenant_b_" + suffix
	authenticator, err := auth.New(auth.ModeAPIKey, []auth.Key{
		{Name: "tenant-a", Tenant: tenantA, SHA256: auth.Hash(tokenA)},
		{Name: "tenant-b", Tenant: tenantB, SHA256: auth.Hash(tokenB)},
	})
	if err != nil {
		t.Fatalf("build authenticator: %v", err)
	}
	cfg := testAPIConfig(false)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	pub := &apiTestPublisher{}
	svc := ingest.New(st, pub, nil, log, "events")
	handler := New(Deps{
		Config: cfg,
		Store:  st,
		Ingest: svc,
		Auth:   authenticator,
		Log:    log,
	}).Handler()

	eventID := uuid.NewString()
	eventBody := map[string]any{
		"id":          eventID,
		"type":        "power_outage",
		"source":      sourceA,
		"severity":    4,
		"description": "tenant isolation fixture",
		"latitude":    47.6062,
		"longitude":   -122.3321,
	}
	payload, err := json.Marshal(eventBody)
	if err != nil {
		t.Fatal(err)
	}

	rec := apiKeyRequest(t, handler, http.MethodPost, "/api/v1/events", "", payload)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401; body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("WWW-Authenticate") == "" {
		t.Fatal("unauthenticated response is missing WWW-Authenticate")
	}

	rec = apiKeyRequest(t, handler, http.MethodPost, "/api/v1/events", tokenA, payload)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("tenant A create status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	var createdResponse domain.Event
	if err := json.Unmarshal(decodeAPIEnvelope(t, rec).Data, &createdResponse); err != nil {
		t.Fatalf("decode tenant A create response: %v", err)
	}
	if createdResponse.TenantID != tenantA {
		t.Fatalf("created tenant_id = %q, want %q", createdResponse.TenantID, tenantA)
	}

	rec = apiKeyRequest(t, handler, http.MethodGet, "/api/v1/events/"+eventID, tokenB, nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("tenant B cross-read status = %d, want 404; body=%s", rec.Code, rec.Body.String())
	}

	rec = apiKeyRequest(t, handler, http.MethodGet, "/api/v1/events", tokenB, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("tenant B list status = %d; body=%s", rec.Code, rec.Body.String())
	}
	env := decodeAPIEnvelope(t, rec)
	if env.Meta.Count != 0 {
		t.Fatalf("tenant B event count = %d, want 0", env.Meta.Count)
	}

	rec = apiKeyRequest(t, handler, http.MethodGet, "/api/v1/metrics/summary?window=24h", tokenB, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("tenant B summary status = %d; body=%s", rec.Code, rec.Body.String())
	}
	var summary struct {
		TotalEvents int64 `json:"total_events"`
	}
	summaryEnv := decodeAPIEnvelope(t, rec)
	if err := json.Unmarshal(summaryEnv.Data, &summary); err != nil {
		t.Fatalf("decode tenant B summary: %v", err)
	}
	if summary.TotalEvents != 0 {
		t.Fatalf("tenant B summary events = %d, want 0", summary.TotalEvents)
	}

	rec = apiKeyRequest(t, handler, http.MethodPost, "/api/v1/events", tokenB, payload)
	if rec.Code != http.StatusConflict {
		t.Fatalf("cross-tenant id reuse status = %d, want 409; body=%s", rec.Code, rec.Body.String())
	}
	env = decodeAPIEnvelope(t, rec)
	if env.Error.Code != "id_conflict" {
		t.Fatalf("cross-tenant error code = %q, want id_conflict", env.Error.Code)
	}

	rec = apiKeyRequest(t, handler, http.MethodGet, "/api/v1/events/"+eventID, tokenA, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("tenant A read status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	created := decodeAPIData[domain.Event](t, decodeAPIEnvelope(t, rec))
	if created.ID.String() != eventID {
		t.Fatalf("tenant A event id = %s, want %s", created.ID, eventID)
	}

	tenantBEvent := map[string]any{
		"id":          uuid.NewString(),
		"type":        "transit_delay",
		"source":      sourceB,
		"severity":    2,
		"description": "tenant B event",
		"latitude":    47.61,
		"longitude":   -122.33,
	}
	tenantBPayload, err := json.Marshal(tenantBEvent)
	if err != nil {
		t.Fatal(err)
	}
	rec = apiKeyRequest(t, handler, http.MethodPost, "/api/v1/events", tokenB, tenantBPayload)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("tenant B create status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	rec = apiKeyRequest(t, handler, http.MethodGet, "/api/v1/events", tokenA, nil)
	env = decodeAPIEnvelope(t, rec)
	if env.Meta.Count != 1 {
		t.Fatalf("tenant A event count after tenant B ingest = %d, want 1", env.Meta.Count)
	}
}
