package geography

import (
	"strings"
	"testing"
)

const neighborhoodFixture = `{
  "type": "FeatureCollection",
  "bbox": [-123, 47, -122, 48],
  "features": [
    {
      "type": "Feature",
      "id": "district-a",
      "properties": {"name": "District A", "population": 12000},
      "geometry": {"type": "Polygon", "coordinates": [[
        [-122.35, 47.60], [-122.34, 47.60], [-122.34, 47.61], [-122.35, 47.61], [-122.35, 47.60]
      ]]}
    },
    {
      "type": "Feature",
      "properties": {"id": "district-b", "name": "District B", "population": 8000},
      "geometry": {"type": "MultiPolygon", "coordinates": [[[
        [-122.33, 47.60], [-122.32, 47.60], [-122.32, 47.61], [-122.33, 47.61], [-122.33, 47.60]
      ]]]}
    }
  ]
}`

const assetFixture = `{
  "type": "FeatureCollection",
  "features": [
    {"type": "Feature", "id": "stop-1", "properties": {"name": "Central Stop", "asset_type": "transit_stop", "neighborhood_id": "district-a"}, "geometry": {"type": "Point", "coordinates": [-122.345, 47.605]}},
    {"type": "Feature", "id": 42, "properties": {"name": "Substation", "asset_type": "substation"}, "geometry": {"type": "Point", "coordinates": [-122.325, 47.605]}}
  ]
}`

func TestParseNeighborhoods(t *testing.T) {
	got, err := ParseNeighborhoods([]byte(neighborhoodFixture))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("len = %d, want 2", len(got))
	}
	if got[0].ID != "district-a" || got[0].Name != "District A" || got[0].Population != 12000 {
		t.Fatalf("unexpected first feature: %+v", got[0])
	}
	if !strings.Contains(string(got[0].Geometry), "Polygon") || strings.Contains(string(got[0].Geometry), "crs") {
		t.Fatalf("geometry was not normalized: %s", got[0].Geometry)
	}
	if got[1].Geometry == nil || !strings.Contains(string(got[1].Geometry), "MultiPolygon") {
		t.Fatalf("multipolygon geometry = %s", got[1].Geometry)
	}
}

func TestParseAssets(t *testing.T) {
	got, err := ParseAssets([]byte(assetFixture))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("len = %d, want 2", len(got))
	}
	if got[0].ID != "42" || got[0].AssetType != "substation" {
		t.Fatalf("numeric feature id was not accepted: %+v", got[0])
	}
	if got[1].ID != "stop-1" || got[1].NeighborhoodID != "district-a" {
		t.Fatalf("unexpected asset: %+v", got[1])
	}
	if got[1].Longitude != -122.345 || got[1].Latitude != 47.605 {
		t.Fatalf("coordinates = %v,%v", got[1].Longitude, got[1].Latitude)
	}
}

func TestParseNeighborhoodsRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "trailing values",
			body: neighborhoodFixture + ` {}`,
			want: "exactly one FeatureCollection",
		},
		{
			name: "wrong collection type",
			body: `{"type":"Feature","features":[]}`,
			want: "want FeatureCollection",
		},
		{
			name: "missing id",
			body: `{"type":"FeatureCollection","features":[{"type":"Feature","properties":{"name":"A","population":1},"geometry":{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}}]}`,
			want: "id is required",
		},
		{
			name: "bad population",
			body: `{"type":"FeatureCollection","features":[{"type":"Feature","id":"a","properties":{"name":"A","population":0},"geometry":{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}}]}`,
			want: "population must be a positive integer",
		},
		{
			name: "wrong geometry",
			body: `{"type":"FeatureCollection","features":[{"type":"Feature","id":"a","properties":{"name":"A","population":1},"geometry":{"type":"Point","coordinates":[0,0]}}]}`,
			want: "not Polygon or MultiPolygon",
		},
		{
			name: "out of bounds",
			body: `{"type":"FeatureCollection","features":[{"type":"Feature","id":"a","properties":{"name":"A","population":1},"geometry":{"type":"Polygon","coordinates":[[[181,0],[182,0],[182,1],[181,1],[181,0]]]}}]}`,
			want: "outside WGS84 bounds",
		},
		{
			name: "unclosed ring",
			body: `{"type":"FeatureCollection","features":[{"type":"Feature","id":"a","properties":{"name":"A","population":1},"geometry":{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1]]]}}]}`,
			want: "must be closed",
		},
		{
			name: "duplicate id",
			body: `{"type":"FeatureCollection","features":[{"type":"Feature","id":"a","properties":{"name":"A","population":1},"geometry":{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}},{"type":"Feature","id":"a","properties":{"name":"B","population":1},"geometry":{"type":"Polygon","coordinates":[[[2,0],[3,0],[3,1],[2,1],[2,0]]]}}]}`,
			want: "duplicate neighborhood id",
		},
		{
			name: "wrong crs",
			body: `{"type":"FeatureCollection","features":[{"type":"Feature","id":"a","properties":{"name":"A","population":1},"geometry":{"type":"Polygon","crs":{"type":"name","properties":{"name":"EPSG:3857"}},"coordinates":[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}}]}`,
			want: "not WGS84",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseNeighborhoods([]byte(tt.body))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want containing %q", err, tt.want)
			}
		})
	}
}

func TestParseAssetsRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "unknown type",
			body: `{"type":"FeatureCollection","features":[{"type":"Feature","id":"a","properties":{"name":"A","asset_type":"camera"},"geometry":{"type":"Point","coordinates":[0,0]}}]}`,
			want: "is not supported",
		},
		{
			name: "not a point",
			body: `{"type":"FeatureCollection","features":[{"type":"Feature","id":"a","properties":{"name":"A","asset_type":"school"},"geometry":{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}}]}`,
			want: "must be a Point",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseAssets([]byte(tt.body))
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %v, want containing %q", err, tt.want)
			}
		})
	}
}
