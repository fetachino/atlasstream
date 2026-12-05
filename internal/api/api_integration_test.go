package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/broker"
	"github.com/fetachino/atlasstream/internal/config"
	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/ingest"
	"github.com/fetachino/atlasstream/internal/store"
)

type apiTestPublisher struct {
	mu    sync.Mutex
	calls []string
}

func (p *apiTestPublisher) Publish(_ context.Context, subject string, _ []byte, _ broker.PublishOptions) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, subject)
	return nil
}

func (p *apiTestPublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.calls)
}

type apiTestEnvelope struct {
	Data json.RawMessage `json:"data"`
	Meta struct {
		Count      int    `json:"count"`
		Limit      int    `json:"limit"`
		NextCursor string `json:"next_cursor"`
		Created    bool   `json:"created"`
		Duplicate  bool   `json:"duplicate"`
	} `json:"meta"`
	Error struct {
		Code    string              `json:"code"`
		Details []domain.FieldError `json:"details"`
	} `json:"error"`
}

type apiTestEventDetail struct {
	domain.Event
	Enrichment domain.Enrichment `json:"enrichment"`
}

func apiTestRequest(t *testing.T, h http.Handler, method, path string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req := httptest.NewRequest(method, path, reader)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decodeAPIEnvelope(t *testing.T, rec *httptest.ResponseRecorder) apiTestEnvelope {
	t.Helper()
	var env apiTestEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode response envelope: %v; body=%s", err, rec.Body.String())
	}
	return env
}

func decodeAPIData[T any](t *testing.T, env apiTestEnvelope) T {
	t.Helper()
	var out T
	if len(env.Data) == 0 {
		t.Fatal("response did not contain data")
	}
	if err := json.Unmarshal(env.Data, &out); err != nil {
		t.Fatalf("decode response data: %v; data=%s", err, string(env.Data))
	}
	return out
}

func TestIntegrationAPIEventLifecycle(t *testing.T) {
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
	source := "api-itest-" + suffix
	neighborhoodID := "api_itest_nbhd_" + suffix
	assetID := "api_itest_asset_" + suffix
	neighborhoodName := "API Integration Neighborhood " + suffix
	assetName := "API Integration Asset " + suffix
	const longitude = -122.3321
	const latitude = 47.6062
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, _ = st.Pool().Exec(cleanupCtx, `DELETE FROM dead_letters WHERE event_id IN (SELECT id FROM events WHERE source = $1)`, source)
		_, _ = st.Pool().Exec(cleanupCtx, `DELETE FROM events WHERE source = $1`, source)
		_, _ = st.Pool().Exec(cleanupCtx, `DELETE FROM assets WHERE id = $1`, assetID)
		_, _ = st.Pool().Exec(cleanupCtx, `DELETE FROM neighborhoods WHERE id = $1`, neighborhoodID)
	})

	_, err = st.Pool().Exec(ctx, `
		INSERT INTO neighborhoods (id, name, population, geom)
		VALUES ($1, $2, 1200, ST_GeomFromText(
		  'POLYGON((-122.3350 47.6045, -122.3295 47.6045, -122.3295 47.6079, -122.3350 47.6079, -122.3350 47.6045))', 4326))
		ON CONFLICT (id) DO NOTHING`, neighborhoodID, neighborhoodName)
	if err != nil {
		t.Fatalf("insert integration neighborhood: %v", err)
	}
	if err := st.UpsertAsset(ctx, store.Asset{
		ID:             assetID,
		Name:           assetName,
		AssetType:      "transit_stop",
		NeighborhoodID: neighborhoodID,
		Location:       domain.Point{Latitude: latitude, Longitude: longitude},
	}); err != nil {
		t.Fatalf("insert integration asset: %v", err)
	}

	cfg := testAPIConfig(false)
	cfg.Engine.Workers = 3
	cfg.Engine.QueueDepth = 16
	cfg.Engine.MaxAttempts = 5
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	pub := &apiTestPublisher{}
	svc := ingest.New(st, pub, nil, log, "events")
	srv := New(Deps{
		Config: cfg,
		Store:  st,
		Ingest: svc,
		Log:    log,
	})
	handler := srv.Handler()

	eventID := uuid.NewString()
	eventBody := map[string]any{
		"id":          eventID,
		"type":        "road_closure",
		"source":      source,
		"severity":    4,
		"description": "API integration fixture closure",
		"latitude":    latitude,
		"longitude":   longitude,
		"attributes":  map[string]any{"fixture": true, "lane_count": 2},
	}
	payload, err := json.Marshal(eventBody)
	if err != nil {
		t.Fatal(err)
	}

	rec := apiTestRequest(t, handler, http.MethodPost, "/api/v1/events", payload)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("create status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	env := decodeAPIEnvelope(t, rec)
	if !env.Meta.Created || env.Meta.Duplicate {
		t.Fatalf("create meta = %+v, want created-only", env.Meta)
	}
	created := decodeAPIData[domain.Event](t, env)
	if created.ID.String() != eventID {
		t.Fatalf("created id = %s, want %s", created.ID, eventID)
	}
	if created.Status != domain.StatusAccepted {
		t.Fatalf("created status = %q, want accepted", created.Status)
	}
	if created.ImpactRadius <= 0 {
		t.Fatalf("created impact radius = %d, want positive", created.ImpactRadius)
	}
	if pub.count() != 1 {
		t.Fatalf("publisher calls = %d, want 1", pub.count())
	}

	rec = apiTestRequest(t, handler, http.MethodPost, "/api/v1/events", payload)
	if rec.Code != http.StatusOK {
		t.Fatalf("duplicate status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	env = decodeAPIEnvelope(t, rec)
	if env.Meta.Created || !env.Meta.Duplicate {
		t.Fatalf("duplicate meta = %+v, want duplicate-only", env.Meta)
	}

	conflictBody := map[string]any{}
	for key, value := range eventBody {
		conflictBody[key] = value
	}
	conflictBody["description"] = "API integration fixture conflict"
	conflictPayload, err := json.Marshal(conflictBody)
	if err != nil {
		t.Fatal(err)
	}
	rec = apiTestRequest(t, handler, http.MethodPost, "/api/v1/events", conflictPayload)
	if rec.Code != http.StatusConflict {
		t.Fatalf("conflict status = %d, want 409; body=%s", rec.Code, rec.Body.String())
	}
	env = decodeAPIEnvelope(t, rec)
	if env.Error.Code != "id_conflict" {
		t.Fatalf("conflict code = %q, want id_conflict", env.Error.Code)
	}

	invalidBody := map[string]any{}
	for key, value := range eventBody {
		invalidBody[key] = value
	}
	invalidBody["id"] = uuid.NewString()
	invalidBody["severity"] = 9
	invalidPayload, err := json.Marshal(invalidBody)
	if err != nil {
		t.Fatal(err)
	}
	rec = apiTestRequest(t, handler, http.MethodPost, "/api/v1/events", invalidPayload)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("validation status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}
	env = decodeAPIEnvelope(t, rec)
	if env.Error.Code != "validation_error" || len(env.Error.Details) == 0 {
		t.Fatalf("validation error = %+v, want details", env.Error)
	}

	rec = apiTestRequest(t, handler, http.MethodGet, "/api/v1/events/"+eventID, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("pre-enrichment detail status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	detail := decodeAPIData[apiTestEventDetail](t, decodeAPIEnvelope(t, rec))
	if detail.Status != domain.StatusAccepted {
		t.Fatalf("pre-enrichment status = %q, want accepted", detail.Status)
	}
	if len(detail.Enrichment.Neighborhoods) != 0 || len(detail.Enrichment.Assets) != 0 {
		t.Fatalf("pre-enrichment data = %+v, want empty", detail.Enrichment)
	}

	if _, err := st.BeginProcessing(ctx, created.ID, 1); err != nil {
		t.Fatalf("begin processing fixture: %v", err)
	}
	enrichment, err := st.CompleteProcessing(ctx, created.ID, 1)
	if err != nil {
		t.Fatalf("complete processing fixture: %v", err)
	}
	if len(enrichment.Neighborhoods) == 0 || enrichment.Neighborhoods[0].NeighborhoodID != neighborhoodID {
		t.Fatalf("fixture enrichment = %+v, want neighborhood %s", enrichment, neighborhoodID)
	}
	if len(enrichment.Assets) == 0 || enrichment.Assets[0].AssetID != assetID {
		t.Fatalf("fixture asset enrichment = %+v, want asset %s", enrichment, assetID)
	}

	rec = apiTestRequest(t, handler, http.MethodGet, "/api/v1/events/"+eventID, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("processed detail status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	detail = decodeAPIData[apiTestEventDetail](t, decodeAPIEnvelope(t, rec))
	if detail.Status != domain.StatusProcessed {
		t.Fatalf("processed status = %q, want processed", detail.Status)
	}
	foundProcessedArea := false
	for _, area := range detail.Enrichment.Neighborhoods {
		if area.NeighborhoodID == neighborhoodID {
			foundProcessedArea = true
		}
	}
	if !foundProcessedArea {
		t.Fatalf("processed areas = %+v, want fixture neighborhood %s", detail.Enrichment.Neighborhoods, neighborhoodID)
	}
	foundProcessedAsset := false
	for _, asset := range detail.Enrichment.Assets {
		if asset.AssetID == assetID {
			foundProcessedAsset = true
		}
	}
	if !foundProcessedAsset {
		t.Fatalf("processed assets = %+v, want fixture asset %s", detail.Enrichment.Assets, assetID)
	}

	rec = apiTestRequest(t, handler, http.MethodGet, "/api/v1/events?source="+url.QueryEscape(source)+"&limit=10", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	env = decodeAPIEnvelope(t, rec)
	items := decodeAPIData[[]store.EventListItem](t, env)
	if len(items) != 1 || items[0].ID.String() != eventID || env.Meta.Count != 1 {
		t.Fatalf("list items = %+v, meta = %+v; want one fixture event", items, env.Meta)
	}
	if !items[0].Status.Valid() || items[0].Status != domain.StatusProcessed {
		t.Fatalf("list status = %q, want processed", items[0].Status)
	}
	foundListArea := false
	for _, area := range items[0].AffectedAreas {
		if area.NeighborhoodID == neighborhoodID {
			foundListArea = true
		}
	}
	if !foundListArea || items[0].AffectedAssetCount < 1 {
		t.Fatalf("list enrichment = areas %+v, assets %d; want fixture neighborhood and at least one asset", items[0].AffectedAreas, items[0].AffectedAssetCount)
	}

	nearbyPath := fmt.Sprintf("/api/v1/events/nearby?lat=%.6f&lon=%.6f&radius_m=100", latitude, longitude)
	rec = apiTestRequest(t, handler, http.MethodGet, nearbyPath, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("nearby status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	nearby := decodeAPIData[[]store.NearbyEvent](t, decodeAPIEnvelope(t, rec))
	foundNearby := false
	for _, item := range nearby {
		if item.Event.ID.String() == eventID {
			foundNearby = true
			if item.DistanceM < 0 {
				t.Fatalf("nearby distance = %f, want non-negative", item.DistanceM)
			}
		}
	}
	if !foundNearby {
		t.Fatalf("nearby response did not contain %s: %+v", eventID, nearby)
	}

	rec = apiTestRequest(t, handler, http.MethodGet, "/api/v1/areas/affected?window=24h&min_severity=1&limit=50", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("affected areas status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	areas := decodeAPIData[[]store.AreaDisruption](t, decodeAPIEnvelope(t, rec))
	foundArea := false
	for _, area := range areas {
		if area.NeighborhoodID == neighborhoodID {
			foundArea = true
			if area.EventCount < 1 {
				t.Fatalf("fixture area event count = %d, want positive", area.EventCount)
			}
		}
	}
	if !foundArea {
		t.Fatalf("affected areas did not contain %s: %+v", neighborhoodID, areas)
	}

	rec = apiTestRequest(t, handler, http.MethodGet, "/api/v1/neighborhoods", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("neighborhoods status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	neighborhoods := decodeAPIData[[]store.Neighborhood](t, decodeAPIEnvelope(t, rec))
	foundNeighborhood := false
	for _, neighborhood := range neighborhoods {
		if neighborhood.ID == neighborhoodID {
			foundNeighborhood = true
			if neighborhood.Name != neighborhoodName {
				t.Fatalf("fixture neighborhood name = %q, want %q", neighborhood.Name, neighborhoodName)
			}
		}
	}
	if !foundNeighborhood {
		t.Fatalf("neighborhoods did not contain %s", neighborhoodID)
	}

	rec = apiTestRequest(t, handler, http.MethodGet, "/api/v1/metrics/summary?window=24h", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics summary status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	summary := decodeAPIData[store.MetricsSummary](t, decodeAPIEnvelope(t, rec))
	if summary.TotalEvents < 1 || summary.StatusCounts["processed"] < 1 {
		t.Fatalf("metrics summary = %+v, want at least one processed fixture", summary)
	}

	rec = apiTestRequest(t, handler, http.MethodGet, "/api/v1/system/overview", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("overview status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	overview := decodeAPIData[struct {
		StatusCounts      map[string]int64 `json:"status_counts"`
		Workers           int              `json:"workers"`
		FailureLabEnabled bool             `json:"failure_lab_enabled"`
	}](t, decodeAPIEnvelope(t, rec))
	if overview.StatusCounts["processed"] < 1 {
		t.Fatalf("overview status counts = %+v, want processed fixture", overview.StatusCounts)
	}
	if overview.Workers != cfg.Engine.Workers {
		t.Fatalf("overview workers = %d, want %d", overview.Workers, cfg.Engine.Workers)
	}
	if overview.FailureLabEnabled {
		t.Fatal("failure lab should be disabled in this test")
	}

	rec = apiTestRequest(t, handler, http.MethodGet, "/ready", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("ready status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	ready := decodeAPIData[map[string]any](t, decodeAPIEnvelope(t, rec))
	if ready["status"] != "ready" {
		t.Fatalf("ready data = %+v, want status ready", ready)
	}

	rec = apiTestRequest(t, handler, http.MethodGet, "/api/v1/events/"+uuid.NewString(), nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing event status = %d, want 404; body=%s", rec.Code, rec.Body.String())
	}
	env = decodeAPIEnvelope(t, rec)
	if env.Error.Code != "not_found" {
		t.Fatalf("missing event code = %q, want not_found", env.Error.Code)
	}

	rec = apiTestRequest(t, handler, http.MethodGet, "/api/v1/events/not-a-uuid", nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid id status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}
	env = decodeAPIEnvelope(t, rec)
	if env.Error.Code != "invalid_id" {
		t.Fatalf("invalid id code = %q, want invalid_id", env.Error.Code)
	}

	rec = apiTestRequest(t, handler, http.MethodGet, "/api/v1/events?cursor=not-a-cursor", nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid cursor status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}
	env = decodeAPIEnvelope(t, rec)
	if env.Error.Code != "invalid_cursor" {
		t.Fatalf("invalid cursor code = %q, want invalid_cursor", env.Error.Code)
	}

	rec = apiTestRequest(t, handler, http.MethodDelete, "/api/v1/events", nil)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("method status = %d, want 405; body=%s", rec.Code, rec.Body.String())
	}
	env = decodeAPIEnvelope(t, rec)
	if env.Error.Code != "method_not_allowed" {
		t.Fatalf("method code = %q, want method_not_allowed", env.Error.Code)
	}
}
