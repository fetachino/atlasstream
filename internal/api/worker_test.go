package api

import (
	"net/http"
	"testing"
)

func TestWorkerOnlyExposesOperationalRoutes(t *testing.T) {
	h := New(Deps{Config: testAPIConfig(false), WorkerOnly: true}).Handler()
	rec := apiTestRequest(t, h, http.MethodGet, "/health", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("health status = %d", rec.Code)
	}
	rec = apiTestRequest(t, h, http.MethodPost, "/api/v1/events", []byte(`{}`))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("worker public API status = %d, want 404", rec.Code)
	}
}
