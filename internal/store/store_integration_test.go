package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/config"
	"github.com/fetachino/atlasstream/internal/domain"
)

func integrationStore(t *testing.T) *Store {
	t.Helper()
	url := os.Getenv("ATLAS_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("ATLAS_TEST_DATABASE_URL is not set")
	}
	cfg := config.Database{
		URL:            url,
		MaxConns:       4,
		MinConns:       0,
		ConnectTimeout: 5 * time.Second,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	st, err := Open(ctx, cfg, nil, nil)
	if err != nil {
		t.Fatalf("open integration database: %v", err)
	}
	t.Cleanup(st.Close)
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate integration database: %v", err)
	}
	return st
}

func integrationEvent(source string, at time.Time) domain.Event {
	return domain.Event{
		ID:           uuid.New(),
		Type:         domain.TypeRoadClosure,
		Source:       source,
		Severity:     4,
		Description:  "Integration fixture closure",
		Location:     domain.Point{Latitude: 47.6062, Longitude: -122.3321},
		OccurredAt:   at.UTC(),
		ReceivedAt:   at.UTC(),
		Status:       domain.StatusAccepted,
		ImpactRadius: 300,
		Attributes:   map[string]json.RawMessage{"fixture": json.RawMessage(`true`)},
	}
}

func cleanupEvent(t *testing.T, st *Store, id uuid.UUID) {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = st.Pool().Exec(ctx, `DELETE FROM dead_letters WHERE event_id = $1`, id)
		_, _ = st.Pool().Exec(ctx, `DELETE FROM events WHERE id = $1`, id)
	})
}

func TestIntegrationEventLifecycleAndSpatialEnrichment(t *testing.T) {
	st := integrationStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	suffix := uuid.NewString()[:8]
	neighborhoodID := "itest_nbhd_" + suffix
	assetID := "itest_asset_" + suffix
	now := time.Now().UTC()
	event := integrationEvent("itest_"+suffix, now)
	cleanupEvent(t, st, event.ID)

	_, err := st.Pool().Exec(ctx, `
    INSERT INTO neighborhoods (id, name, population, geom)
    VALUES ($1, $2, 1000, ST_GeomFromText(
      'POLYGON((-122.3345 47.6045, -122.3295 47.6045, -122.3295 47.6079, -122.3345 47.6079, -122.3345 47.6045))', 4326))
    ON CONFLICT (id) DO NOTHING`, neighborhoodID, "Integration Neighborhood "+suffix)
	if err != nil {
		t.Fatalf("insert neighborhood: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = st.Pool().Exec(cleanupCtx, `DELETE FROM assets WHERE id = $1`, assetID)
		_, _ = st.Pool().Exec(cleanupCtx, `DELETE FROM neighborhoods WHERE id = $1`, neighborhoodID)
	})
	if err := st.UpsertAsset(ctx, Asset{
		ID: assetID, Name: "Integration Asset " + suffix, AssetType: "transit_stop",
		NeighborhoodID: neighborhoodID,
		Location:       event.Location,
	}); err != nil {
		t.Fatalf("insert asset: %v", err)
	}

	created, err := st.CreateEvent(ctx, event)
	if err != nil || !created {
		t.Fatalf("CreateEvent = %v, %v", created, err)
	}
	created, err = st.CreateEvent(ctx, event)
	if err != nil || created {
		t.Fatalf("duplicate CreateEvent = %v, %v; want false, nil", created, err)
	}
	if err := st.MarkPublished(ctx, event.ID, now); err != nil {
		t.Fatal(err)
	}

	claimed, err := st.BeginProcessing(ctx, event.ID, 1)
	if err != nil {
		t.Fatalf("BeginProcessing: %v", err)
	}
	if claimed.Status != domain.StatusProcessing {
		t.Fatalf("claimed status = %q", claimed.Status)
	}

	enrichment, err := st.CompleteProcessing(ctx, event.ID, 1)
	if err != nil {
		t.Fatalf("CompleteProcessing: %v", err)
	}
	var areaFound, assetFound bool
	for _, area := range enrichment.Neighborhoods {
		if area.NeighborhoodID == neighborhoodID {
			areaFound = true
			if !area.Contains || area.DistanceM > 0.01 {
				t.Fatalf("unexpected area enrichment: %+v", area)
			}
		}
	}
	for _, asset := range enrichment.Assets {
		if asset.AssetID == assetID {
			assetFound = true
			if asset.DistanceM > 0.01 {
				t.Fatalf("asset distance = %v", asset.DistanceM)
			}
		}
	}
	if !areaFound || !assetFound {
		t.Fatalf("missing enrichment rows: areas=%v assets=%v", enrichment.Neighborhoods, enrichment.Assets)
	}

	processed, err := st.GetEvent(ctx, event.ID)
	if err != nil {
		t.Fatal(err)
	}
	if processed.Status != domain.StatusProcessed || processed.ProcessedAt == nil {
		t.Fatalf("processed event = %+v", processed)
	}
	if processed.PublishedAt == nil {
		t.Fatal("published_at was not persisted")
	}
	if _, err := st.BeginProcessing(ctx, event.ID, 2); !errors.Is(err, domain.ErrAlreadyProcessed) {
		t.Fatalf("terminal event BeginProcessing = %v, want ErrAlreadyProcessed", err)
	}

	var srid int
	var mercatorX, mercatorY float64
	err = st.Pool().QueryRow(ctx, `
    SELECT ST_SRID(geom_3857), ST_X(geom_3857), ST_Y(geom_3857)
    FROM events WHERE id = $1`, event.ID).Scan(&srid, &mercatorX, &mercatorY)
	if err != nil {
		t.Fatal(err)
	}
	if srid != 3857 {
		t.Fatalf("generated geometry SRID = %d, want 3857", srid)
	}
	// The same point in Web Mercator is far from the WGS84 degrees; this would
	// fail if the generated column stored untransformed coordinates.
	if mercatorX > -1e7 || mercatorY < 5e6 {
		t.Fatalf("generated geometry looks untransformed: %f,%f", mercatorX, mercatorY)
	}

	nearby, err := st.NearbyEvents(ctx, event.Location, 100, 10)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, candidate := range nearby {
		if candidate.Event.ID == event.ID {
			found = true
			if candidate.DistanceM > 1 {
				t.Fatalf("nearby distance = %v", candidate.DistanceM)
			}
		}
	}
	if !found {
		t.Fatal("processed event was not returned by the nearby query")
	}
}

func TestIntegrationDeadLetterMovesEventToTerminalState(t *testing.T) {
	st := integrationStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	suffix := uuid.NewString()[:8]
	event := integrationEvent("itest_dlq_"+suffix, time.Now().UTC())
	cleanupEvent(t, st, event.ID)
	if created, err := st.CreateEvent(ctx, event); err != nil || !created {
		t.Fatalf("CreateEvent = %v, %v", created, err)
	}
	if _, err := st.BeginProcessing(ctx, event.ID, 1); err != nil {
		t.Fatal(err)
	}

	dl := domain.DeadLetter{
		EventID:  event.ID,
		Subject:  "events.raw.road_closure",
		Reason:   "integration failure",
		Attempts: 5,
		Payload:  json.RawMessage(`{"test":true}`),
		FailedAt: time.Now().UTC(),
	}
	if err := st.RecordDeadLetter(ctx, dl); err != nil {
		t.Fatalf("RecordDeadLetter: %v", err)
	}
	stored, err := st.GetEvent(ctx, event.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != domain.StatusDeadLettered {
		t.Fatalf("status = %q, want dead_lettered", stored.Status)
	}
	if stored.Attempts != 5 || stored.LastError != dl.Reason {
		t.Fatalf("dead letter fields = attempts %d error %q", stored.Attempts, stored.LastError)
	}
	if _, err := st.BeginProcessing(ctx, event.ID, 6); !errors.Is(err, domain.ErrAlreadyProcessed) {
		t.Fatalf("BeginProcessing = %v, want ErrAlreadyProcessed", err)
	}

	var payload []byte
	if err := st.Pool().QueryRow(ctx, `SELECT payload FROM dead_letters WHERE event_id = $1`, event.ID).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if !json.Valid(payload) {
		t.Fatalf("dead-letter payload is invalid JSON: %s", payload)
	}
	if fmt.Sprint(stored.ID) != event.ID.String() {
		t.Fatal("unexpected event identity")
	}
}
