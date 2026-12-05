package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fetachino/atlasstream/internal/config"
	"github.com/fetachino/atlasstream/internal/failurelab"
)

func testAPIConfig(labEnabled bool) config.Config {
	cfg := config.Config{}
	cfg.Env = "development"
	cfg.HTTP.RequestTimeout = 5 * time.Second
	cfg.HTTP.MaxBodyBytes = 1 << 20
	cfg.FailureLab.Enabled = labEnabled
	if labEnabled {
		cfg.FailureLab.Token = "test-token"
	}
	return cfg
}

func apiRequest(t *testing.T, handler http.Handler, method, path, body, token string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestFailureLabRoutesAbsentWhenDisabled(t *testing.T) {
	srv := New(Deps{Config: testAPIConfig(false)})
	rec := apiRequest(t, srv.Handler(), http.MethodGet, "/api/v1/admin/failure-lab", "", "test-token")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
}

func TestFailureLabRequiresToken(t *testing.T) {
	lab := failurelab.New(config.FailureLab{Enabled: true, Token: "test-token"}, nil, nil)
	srv := New(Deps{Config: testAPIConfig(true), FailureLab: lab})

	rec := apiRequest(t, srv.Handler(), http.MethodGet, "/api/v1/admin/failure-lab", "", "")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d, want 401", rec.Code)
	}
	rec = apiRequest(t, srv.Handler(), http.MethodGet, "/api/v1/admin/failure-lab", "", "wrong-token")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token status = %d, want 401", rec.Code)
	}
	rec = apiRequest(t, srv.Handler(), http.MethodGet, "/api/v1/admin/failure-lab", "", "test-token")
	if rec.Code != http.StatusOK {
		t.Fatalf("authorized status = %d, body %s", rec.Code, rec.Body.String())
	}
	var envelope struct {
		Data struct {
			Enabled bool              `json:"enabled"`
			Modes   []failurelab.Mode `json:"modes"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	if !envelope.Data.Enabled {
		t.Fatal("lab state should report enabled")
	}
}

func TestFailureLabRejectsUnknownMode(t *testing.T) {
	lab := failurelab.New(config.FailureLab{Enabled: true, Token: "test-token"}, nil, nil)
	srv := New(Deps{Config: testAPIConfig(true), FailureLab: lab})
	rec := apiRequest(t, srv.Handler(), http.MethodPost, "/api/v1/admin/failure-lab/activate", `{"mode":"meteor_strike"}`, "test-token")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", rec.Code, rec.Body.String())
	}
}

func TestFailureLabDatabaseFaultAndRecovery(t *testing.T) {
	lab := failurelab.New(config.FailureLab{Enabled: true, Token: "test-token"}, nil, nil)
	srv := New(Deps{Config: testAPIConfig(true), FailureLab: lab})

	rec := apiRequest(t, srv.Handler(), http.MethodPost, "/api/v1/admin/failure-lab/activate", `{"mode":"db_unavailable","duration_seconds":30}`, "test-token")
	if rec.Code != http.StatusAccepted {
		t.Fatalf("activate status = %d: %s", rec.Code, rec.Body.String())
	}

	rec = apiRequest(t, srv.Handler(), http.MethodGet, "/health", "", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("health was blocked by a database fault: %d", rec.Code)
	}
	rec = apiRequest(t, srv.Handler(), http.MethodGet, "/api/v1/events", "", "")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("API status = %d, want 503", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("503 response is missing Retry-After")
	}
	rec = apiRequest(t, srv.Handler(), http.MethodGet, "/api/v1/admin/failure-lab", "", "test-token")
	if rec.Code != http.StatusOK {
		t.Fatalf("control plane was blocked: %d", rec.Code)
	}

	rec = apiRequest(t, srv.Handler(), http.MethodPost, "/api/v1/admin/failure-lab/stop", "", "test-token")
	if rec.Code != http.StatusOK {
		t.Fatalf("stop status = %d", rec.Code)
	}
	var envelope struct {
		Data failurelab.State `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope.Data.Active {
		t.Fatalf("fault still active after stop: %+v", envelope.Data)
	}
}

func TestFailureLabTrafficSpikeNeedsIngest(t *testing.T) {
	lab := failurelab.New(config.FailureLab{Enabled: true, Token: "test-token"}, nil, nil)
	srv := New(Deps{Config: testAPIConfig(true), FailureLab: lab})
	rec := apiRequest(t, srv.Handler(), http.MethodPost, "/api/v1/admin/failure-lab/activate", `{"mode":"traffic_spike","count":5}`, "test-token")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503: %s", rec.Code, rec.Body.String())
	}
}
