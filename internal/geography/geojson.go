// Package geography parses the GeoJSON reference data used for spatial
// enrichment. It deliberately accepts FeatureCollections only: the import
// surface is small enough to validate strictly and to diff in review.
package geography

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strings"
)

// NeighborhoodFeature is one polygon in the reference catalog.
type NeighborhoodFeature struct {
	ID         string
	Name       string
	Population int
	Geometry   json.RawMessage
}

// AssetFeature is one point asset in the reference catalog.
type AssetFeature struct {
	ID             string
	Name           string
	AssetType      string
	NeighborhoodID string
	Longitude      float64
	Latitude       float64
}

// Catalog is a validated set of reference features.
type Catalog struct {
	Neighborhoods []NeighborhoodFeature
	Assets        []AssetFeature
}

var assetTypes = map[string]bool{
	"transit_stop": true, "substation": true, "road_link": true, "school": true,
	"hospital": true, "fire_station": true, "public_facility": true,
}

var neighborhoodGeometryTypes = map[string]bool{"Polygon": true, "MultiPolygon": true}

type featureCollection struct {
	Type     string    `json:"type"`
	Features []feature `json:"features"`
}

type feature struct {
	Type       string                     `json:"type"`
	ID         json.RawMessage            `json:"id"`
	Properties map[string]json.RawMessage `json:"properties"`
	Geometry   *geometry                  `json:"geometry"`
}

type geometry struct {
	Type        string          `json:"type"`
	Coordinates json.RawMessage `json:"coordinates"`
	CRS         json.RawMessage `json:"crs"`
}

// Load reads and validates one neighborhoods file and an optional assets
// file. An empty assets path is allowed.
func Load(neighborhoodsPath, assetsPath string) (Catalog, error) {
	if strings.TrimSpace(neighborhoodsPath) == "" {
		return Catalog{}, errors.New("neighborhoods GeoJSON path is required")
	}
	data, err := os.ReadFile(neighborhoodsPath)
	if err != nil {
		return Catalog{}, fmt.Errorf("read neighborhoods: %w", err)
	}
	neighborhoods, err := ParseNeighborhoods(data)
	if err != nil {
		return Catalog{}, fmt.Errorf("neighborhoods: %w", err)
	}
	catalog := Catalog{Neighborhoods: neighborhoods}
	if strings.TrimSpace(assetsPath) != "" {
		data, err := os.ReadFile(assetsPath)
		if err != nil {
			return Catalog{}, fmt.Errorf("read assets: %w", err)
		}
		assets, err := ParseAssets(data)
		if err != nil {
			return Catalog{}, fmt.Errorf("assets: %w", err)
		}
		catalog.Assets = assets
	}
	return catalog, nil
}

// ParseNeighborhoods validates a FeatureCollection of Polygon or MultiPolygon
// features. Each feature needs an id (or properties.id), a name, a positive
// population, and WGS84 coordinates.
func ParseNeighborhoods(data []byte) ([]NeighborhoodFeature, error) {
	collection, err := decodeCollection(data)
	if err != nil {
		return nil, err
	}
	if len(collection.Features) == 0 {
		return nil, errors.New("FeatureCollection contains no neighborhoods")
	}
	ids := make(map[string]bool, len(collection.Features))
	names := make(map[string]bool, len(collection.Features))
	out := make([]NeighborhoodFeature, 0, len(collection.Features))
	for i, f := range collection.Features {
		label := fmt.Sprintf("neighborhood feature %d", i+1)
		id, err := featureID(f)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", label, err)
		}
		name, err := requiredString(f.Properties, "name")
		if err != nil {
			return nil, fmt.Errorf("%s (%s): %w", label, id, err)
		}
		population, err := requiredPositiveInt(f.Properties, "population")
		if err != nil {
			return nil, fmt.Errorf("%s (%s): %w", label, id, err)
		}
		if f.Geometry == nil || f.Geometry.Type == "" {
			return nil, fmt.Errorf("%s (%s): geometry is required", label, id)
		}
		if !neighborhoodGeometryTypes[f.Geometry.Type] {
			return nil, fmt.Errorf("%s (%s): geometry type %q is not Polygon or MultiPolygon", label, id, f.Geometry.Type)
		}
		if err := validateCRS(f.Geometry.CRS); err != nil {
			return nil, fmt.Errorf("%s (%s): %w", label, id, err)
		}
		if err := validateCoordinates(f.Geometry.Coordinates, f.Geometry.Type); err != nil {
			return nil, fmt.Errorf("%s (%s): %w", label, id, err)
		}
		if ids[id] {
			return nil, fmt.Errorf("%s: duplicate neighborhood id %q", label, id)
		}
		if names[name] {
			return nil, fmt.Errorf("%s: duplicate neighborhood name %q", label, name)
		}
		ids[id] = true
		names[name] = true
		geometry, err := json.Marshal(struct {
			Type        string          `json:"type"`
			Coordinates json.RawMessage `json:"coordinates"`
		}{Type: f.Geometry.Type, Coordinates: f.Geometry.Coordinates})
		if err != nil {
			return nil, fmt.Errorf("%s (%s): encode geometry: %w", label, id, err)
		}
		out = append(out, NeighborhoodFeature{
			ID: id, Name: name, Population: population, Geometry: geometry,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// ParseAssets validates a FeatureCollection of Point features.
func ParseAssets(data []byte) ([]AssetFeature, error) {
	collection, err := decodeCollection(data)
	if err != nil {
		return nil, err
	}
	if len(collection.Features) == 0 {
		return nil, errors.New("FeatureCollection contains no assets")
	}
	ids := make(map[string]bool, len(collection.Features))
	out := make([]AssetFeature, 0, len(collection.Features))
	for i, f := range collection.Features {
		label := fmt.Sprintf("asset feature %d", i+1)
		id, err := featureID(f)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", label, err)
		}
		name, err := requiredString(f.Properties, "name")
		if err != nil {
			return nil, fmt.Errorf("%s (%s): %w", label, id, err)
		}
		assetType, err := requiredString(f.Properties, "asset_type")
		if err != nil {
			return nil, fmt.Errorf("%s (%s): %w", label, id, err)
		}
		if !assetTypes[assetType] {
			return nil, fmt.Errorf("%s (%s): asset_type %q is not supported", label, id, assetType)
		}
		neighborhoodID, err := optionalString(f.Properties, "neighborhood_id")
		if err != nil {
			return nil, fmt.Errorf("%s (%s): %w", label, id, err)
		}
		if f.Geometry == nil || f.Geometry.Type != "Point" {
			return nil, fmt.Errorf("%s (%s): geometry must be a Point", label, id)
		}
		if err := validateCRS(f.Geometry.CRS); err != nil {
			return nil, fmt.Errorf("%s (%s): %w", label, id, err)
		}
		lon, lat, err := pointCoordinates(f.Geometry.Coordinates)
		if err != nil {
			return nil, fmt.Errorf("%s (%s): %w", label, id, err)
		}
		if ids[id] {
			return nil, fmt.Errorf("%s: duplicate asset id %q", label, id)
		}
		ids[id] = true
		out = append(out, AssetFeature{
			ID: id, Name: name, AssetType: assetType, NeighborhoodID: neighborhoodID,
			Longitude: lon, Latitude: lat,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func decodeCollection(data []byte) (featureCollection, error) {
	var collection featureCollection
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&collection); err != nil {
		return collection, fmt.Errorf("decode GeoJSON: %w", err)
	}
	var trailing json.RawMessage
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return collection, errors.New("GeoJSON must contain exactly one FeatureCollection")
	}
	if collection.Type != "FeatureCollection" {
		return collection, fmt.Errorf("GeoJSON type is %q, want FeatureCollection", collection.Type)
	}
	for i, f := range collection.Features {
		if f.Type != "Feature" {
			return collection, fmt.Errorf("feature %d type is %q, want Feature", i+1, f.Type)
		}
	}
	return collection, nil
}

func featureID(f feature) (string, error) {
	if id, err := optionalString(f.Properties, "id"); err != nil {
		return "", err
	} else if id != "" {
		return id, nil
	}
	if len(f.ID) == 0 || string(f.ID) == "null" {
		return "", errors.New("id is required (feature id or properties.id)")
	}
	var id string
	if err := json.Unmarshal(f.ID, &id); err == nil {
		id = strings.TrimSpace(id)
		if id == "" {
			return "", errors.New("id must not be empty")
		}
		return validateID(id)
	}
	var number json.Number
	if err := json.Unmarshal(f.ID, &number); err == nil {
		return validateID(number.String())
	}
	return "", errors.New("feature id must be a string or number")
}

func requiredString(properties map[string]json.RawMessage, key string) (string, error) {
	value, err := optionalString(properties, key)
	if err != nil {
		return "", err
	}
	if value == "" {
		return "", fmt.Errorf("properties.%s is required", key)
	}
	return value, nil
}

func optionalString(properties map[string]json.RawMessage, key string) (string, error) {
	raw, ok := properties[key]
	if !ok || len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", fmt.Errorf("properties.%s must be a string", key)
	}
	value = strings.TrimSpace(value)
	if len(value) > 200 {
		return "", fmt.Errorf("properties.%s must be at most 200 characters", key)
	}
	if strings.ContainsAny(value, "\x00\r\n") {
		return "", fmt.Errorf("properties.%s contains control characters", key)
	}
	return value, nil
}

func requiredPositiveInt(properties map[string]json.RawMessage, key string) (int, error) {
	raw, ok := properties[key]
	if !ok || len(raw) == 0 || string(raw) == "null" {
		return 0, fmt.Errorf("properties.%s is required", key)
	}
	var value int
	if err := json.Unmarshal(raw, &value); err != nil || value <= 0 {
		return 0, fmt.Errorf("properties.%s must be a positive integer", key)
	}
	return value, nil
}

func validateID(id string) (string, error) {
	id = strings.TrimSpace(id)
	if id == "" || len(id) > 128 {
		return "", errors.New("id must be between 1 and 128 characters")
	}
	if strings.ContainsAny(id, "\x00\r\n") {
		return "", errors.New("id contains control characters")
	}
	return id, nil
}

func validateCRS(raw json.RawMessage) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var crs struct {
		Properties struct {
			Name string `json:"name"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(raw, &crs); err != nil {
		return errors.New("crs must be a GeoJSON CRS object")
	}
	name := strings.ToUpper(crs.Properties.Name)
	if !strings.Contains(name, "CRS84") && !strings.Contains(name, "4326") {
		return fmt.Errorf("CRS %q is not WGS84 (CRS84/EPSG:4326)", crs.Properties.Name)
	}
	return nil
}

func validateCoordinates(raw json.RawMessage, geometryType string) error {
	switch geometryType {
	case "Polygon":
		var rings [][][]float64
		if err := json.Unmarshal(raw, &rings); err != nil {
			return errors.New("polygon coordinates are invalid")
		}
		if len(rings) == 0 {
			return errors.New("polygon has no rings")
		}
		for _, ring := range rings {
			if err := validateRing(ring); err != nil {
				return err
			}
		}
	case "MultiPolygon":
		var polygons [][][][]float64
		if err := json.Unmarshal(raw, &polygons); err != nil {
			return errors.New("multipolygon coordinates are invalid")
		}
		if len(polygons) == 0 {
			return errors.New("multipolygon has no polygons")
		}
		for _, polygon := range polygons {
			if len(polygon) == 0 {
				return errors.New("multipolygon contains an empty polygon")
			}
			for _, ring := range polygon {
				if err := validateRing(ring); err != nil {
					return err
				}
			}
		}
	default:
		return fmt.Errorf("unsupported geometry type %q", geometryType)
	}
	return nil
}

func validateRing(ring [][]float64) error {
	if len(ring) < 4 {
		return errors.New("polygon ring must contain at least four positions")
	}
	if len(ring[0]) < 2 || len(ring[len(ring)-1]) < 2 || ring[0][0] != ring[len(ring)-1][0] || ring[0][1] != ring[len(ring)-1][1] {
		return errors.New("polygon ring must be closed")
	}
	for _, position := range ring {
		if len(position) < 2 {
			return errors.New("position must contain longitude and latitude")
		}
		if err := validateLonLat(position[0], position[1]); err != nil {
			return err
		}
	}
	return nil
}

func pointCoordinates(raw json.RawMessage) (float64, float64, error) {
	var position []float64
	if err := json.Unmarshal(raw, &position); err != nil || len(position) < 2 {
		return 0, 0, errors.New("point coordinates must contain longitude and latitude")
	}
	if err := validateLonLat(position[0], position[1]); err != nil {
		return 0, 0, err
	}
	return position[0], position[1], nil
}

func validateLonLat(lon, lat float64) error {
	if math.IsNaN(lon) || math.IsNaN(lat) || math.IsInf(lon, 0) || math.IsInf(lat, 0) {
		return errors.New("coordinates must be finite")
	}
	if lon < -180 || lon > 180 || lat < -90 || lat > 90 {
		return fmt.Errorf("coordinates %.6f,%.6f are outside WGS84 bounds", lon, lat)
	}
	return nil
}
