package store

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/geography"
)

// TestIntegrationGeographyImport proves the import path is not tied to the
// Seattle seed: a Berlin polygon can be loaded and used for enrichment.
func TestIntegrationGeographyImport(t *testing.T) {
	st := integrationStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	suffix := uuid.NewString()[:8]
	neighborhoodID := "geo_berlin_" + suffix
	assetID := "geo_asset_" + suffix
	name := "Berlin Test District " + suffix
	neighborhoodJSON := fmt.Sprintf(`{
		"type":"FeatureCollection",
		"features":[{
			"type":"Feature",
			"id":%q,
			"properties":{"name":%q,"population":50000},
			"geometry":{"type":"Polygon","coordinates":[[
				[13.39,52.51],[13.42,52.51],[13.42,52.53],[13.39,52.53],[13.39,52.51]
			]]}
		}]
	}`, neighborhoodID, name)
	assetJSON := fmt.Sprintf(`{
		"type":"FeatureCollection",
		"features":[{
			"type":"Feature",
			"id":%q,
			"properties":{"name":"Berlin Test Stop","asset_type":"transit_stop","neighborhood_id":%q},
			"geometry":{"type":"Point","coordinates":[13.405,52.52]}
		}]
	}`, assetID, neighborhoodID)
	neighborhoods, err := geography.ParseNeighborhoods([]byte(neighborhoodJSON))
	if err != nil {
		t.Fatal(err)
	}
	assets, err := geography.ParseAssets([]byte(assetJSON))
	if err != nil {
		t.Fatal(err)
	}
	n := NeighborhoodGeometry{
		Neighborhood: Neighborhood{ID: neighborhoods[0].ID, Name: neighborhoods[0].Name, Population: neighborhoods[0].Population},
		GeoJSON:      neighborhoods[0].Geometry,
	}
	a := Asset{
		ID: assets[0].ID, Name: assets[0].Name, AssetType: assets[0].AssetType,
		NeighborhoodID: assets[0].NeighborhoodID,
		Location:       domain.Point{Latitude: assets[0].Latitude, Longitude: assets[0].Longitude},
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = st.Pool().Exec(cleanupCtx, `DELETE FROM assets WHERE id = $1`, assetID)
		_, _ = st.Pool().Exec(cleanupCtx, `DELETE FROM neighborhoods WHERE id = $1`, neighborhoodID)
	})
	gotN, gotA, err := st.ImportGeography(ctx, []NeighborhoodGeometry{n}, []Asset{a})
	if err != nil {
		t.Fatalf("ImportGeography: %v", err)
	}
	if gotN != 1 || gotA != 1 {
		t.Fatalf("imported = %d/%d, want 1/1", gotN, gotA)
	}

	event := integrationEvent("geo_import_"+suffix, time.Now().UTC())
	event.Location = domain.Point{Latitude: 52.52, Longitude: 13.405}
	event.Description = "Berlin geography import test"
	cleanupEvent(t, st, event.ID)
	if created, err := st.CreateEvent(ctx, event); err != nil || !created {
		t.Fatalf("CreateEvent = %v, %v", created, err)
	}
	if err := st.MarkPublished(ctx, event.ID, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if _, err := st.BeginProcessing(ctx, event.ID, 1); err != nil {
		t.Fatal(err)
	}
	enrichment, err := st.CompleteProcessing(ctx, event.ID, 1)
	if err != nil {
		t.Fatal(err)
	}
	var areaFound, assetFound bool
	for _, area := range enrichment.Neighborhoods {
		if area.NeighborhoodID == neighborhoodID && area.Contains {
			areaFound = true
		}
	}
	for _, gotAsset := range enrichment.Assets {
		if gotAsset.AssetID == assetID {
			assetFound = true
		}
	}
	if !areaFound || !assetFound {
		t.Fatalf("Berlin enrichment missing: areas=%v assets=%v", enrichment.Neighborhoods, enrichment.Assets)
	}
}

func TestIntegrationGeographyImportRollsBack(t *testing.T) {
	st := integrationStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	suffix := uuid.NewString()[:8]
	id := "geo_rollback_" + suffix
	n := NeighborhoodGeometry{
		Neighborhood: Neighborhood{ID: id, Name: "Rollback District " + suffix, Population: 1000},
		GeoJSON:      json.RawMessage(`{"type":"Polygon","coordinates":[[[0,0],[1,1],[1,0],[0,1],[0,0]]]}`),
	}
	// Invalid geometry must fail before the transaction commits, leaving no row.
	if _, _, err := st.ImportGeography(ctx, []NeighborhoodGeometry{n}, nil); err == nil {
		t.Fatal("ImportGeography accepted a self-intersecting polygon")
	}
	var count int
	if err := st.Pool().QueryRow(ctx, `SELECT count(*) FROM neighborhoods WHERE id = $1`, id).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("rollback left %d neighborhood row(s)", count)
	}
}
