package api

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/fetachino/atlasstream/internal/auth"
	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/store"
)

func TestParseEventFilter(t *testing.T) {
	filter, err := parseEventFilter(url.Values{
		"types":        {"power_outage,road_closure"},
		"status":       {"processed,failed"},
		"source":       {" sensor_feed "},
		"min_severity": {"4"},
		"since":        {"2026-01-01T00:00:00Z"},
		"until":        {"2026-01-02T00:00:00Z"},
		"bbox":         {"-122.4,47.5,-122.2,47.7"},
		"limit":        {"25"},
	})
	if err != nil {
		t.Fatalf("parse filter: %v", err)
	}
	if len(filter.Types) != 2 || filter.Types[0] != domain.TypePowerOutage || filter.Types[1] != domain.TypeRoadClosure {
		t.Fatalf("types = %+v", filter.Types)
	}
	if len(filter.Statuses) != 2 || filter.Statuses[0] != domain.StatusProcessed {
		t.Fatalf("statuses = %+v", filter.Statuses)
	}
	if filter.Source != "sensor_feed" || filter.MinSeverity != 4 || filter.Limit != 25 {
		t.Fatalf("filter = %+v", filter)
	}
	if filter.Since == nil || filter.Until == nil || filter.BBox == nil {
		t.Fatalf("time or bbox filter was dropped: %+v", filter)
	}
	if !filter.BBox.Valid() {
		t.Fatalf("bbox = %+v, want valid", filter.BBox)
	}

	invalid := []url.Values{
		{"types": {"meteor_strike"}},
		{"status": {"lost"}},
		{"min_severity": {"6"}},
		{"since": {"yesterday"}},
		{"bbox": {"-122.4,47.5,-122.2"}},
		{"bbox": {"-122.4,47.7,-122.2,47.5"}},
		{"limit": {"0"}},
	}
	for _, values := range invalid {
		if _, err := parseEventFilter(values); err == nil {
			t.Fatalf("parseEventFilter(%v) succeeded, want error", values)
		}
	}
}

func TestCreateEventRejectsBodyOverLimit(t *testing.T) {
	cfg := testAPIConfig(false)
	cfg.HTTP.MaxBodyBytes = 128
	srv := New(Deps{Config: cfg})
	body := `{"type":"road_closure","source":"body_limit","severity":3,` +
		`"description":"` + strings.Repeat("a", 300) + `","latitude":47.6,"longitude":-122.3}`
	rec := apiRequest(t, srv.Handler(), http.MethodPost, "/api/v1/events", body, "")
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413; body=%s", rec.Code, rec.Body.String())
	}
	env := decodeAPIEnvelope(t, rec)
	if env.Error.Code != "payload_too_large" {
		t.Fatalf("error code = %q, want payload_too_large", env.Error.Code)
	}
}

func TestRateLimitRejectsBurst(t *testing.T) {
	cfg := testAPIConfig(false)
	cfg.HTTP.RateLimit = 0.001
	cfg.HTTP.RateBurst = 1
	srv := New(Deps{Config: cfg})

	first := apiRequest(t, srv.Handler(), http.MethodPost, "/api/v1/events", `{`, "")
	if first.Code != http.StatusBadRequest {
		t.Fatalf("first request status = %d, want 400", first.Code)
	}
	second := apiRequest(t, srv.Handler(), http.MethodPost, "/api/v1/events", `{`, "")
	if second.Code != http.StatusTooManyRequests {
		t.Fatalf("second request status = %d, want 429; body=%s", second.Code, second.Body.String())
	}
	if second.Header().Get("Retry-After") != "1" {
		t.Fatalf("Retry-After = %q, want 1", second.Header().Get("Retry-After"))
	}
	env := decodeAPIEnvelope(t, second)
	if env.Error.Code != "rate_limited" {
		t.Fatalf("rate-limit code = %q, want rate_limited", env.Error.Code)
	}

	health := apiRequest(t, srv.Handler(), http.MethodGet, "/health", "", "")
	if health.Code != http.StatusOK {
		t.Fatalf("health after limit = %d, want 200", health.Code)
	}
}

func TestAPIKeyMiddlewareRejectsAndScopesTenant(t *testing.T) {
	keys, err := auth.New(auth.ModeAPIKey, []auth.Key{{
		Name: "demo", Tenant: "seattle", SHA256: auth.Hash("token"), RateLimit: 100, RateBurst: 100,
	}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := testAPIConfig(false)
	cfg.HTTP.AuthMode = "api_key"
	srv := New(Deps{Config: cfg, Auth: keys})
	var gotTenant string
	handler := srv.authenticate(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTenant = store.TenantFromContext(r.Context())
		w.WriteHeader(http.StatusNoContent)
	}))

	unauthorized := httptest.NewRecorder()
	handler.ServeHTTP(unauthorized, httptest.NewRequest(http.MethodGet, "/api/v1/events", nil))
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", unauthorized.Code)
	}
	if unauthorized.Header().Get("WWW-Authenticate") == "" {
		t.Fatal("missing WWW-Authenticate challenge")
	}

	authorized := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/events", nil)
	req.Header.Set("Authorization", "Bearer token")
	handler.ServeHTTP(authorized, req)
	if authorized.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204; body=%s", authorized.Code, authorized.Body.String())
	}
	if gotTenant != "seattle" {
		t.Fatalf("tenant = %q, want seattle", gotTenant)
	}
}

func TestTenantRateLimitRejectsSecondRequest(t *testing.T) {
	keys, err := auth.New(auth.ModeAPIKey, []auth.Key{{
		Name: "demo", Tenant: "seattle", SHA256: auth.Hash("token"), RateLimit: 0.001, RateBurst: 1,
	}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := testAPIConfig(false)
	cfg.HTTP.AuthMode = "api_key"
	srv := New(Deps{Config: cfg, Auth: keys})
	handler := srv.authenticate(srv.rateLimit(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})))
	request := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/events", nil)
		req.Header.Set("X-API-Key", "token")
		handler.ServeHTTP(rec, req)
		return rec
	}
	if rec := request(); rec.Code != http.StatusNoContent {
		t.Fatalf("first status = %d, want 204", rec.Code)
	}
	second := request()
	if second.Code != http.StatusTooManyRequests {
		t.Fatalf("second status = %d, want 429; body=%s", second.Code, second.Body.String())
	}
	if second.Header().Get("Retry-After") != "1" {
		t.Fatalf("Retry-After = %q", second.Header().Get("Retry-After"))
	}
}
