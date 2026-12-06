package store

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/domain"
)

const nearbySQL = `
	WITH origin AS (
	    SELECT ST_Transform(ST_SetSRID(ST_MakePoint($2, $1), 4326), 3857) AS g
	)
	SELECT ` + eventColumns + `, ST_Distance(e.geom_3857, origin.g)
	FROM events e, origin
	WHERE e.status = 'processed'
	  AND e.tenant_id = $5
	  AND ST_DWithin(e.geom_3857, origin.g, $3)
	ORDER BY ST_Distance(e.geom_3857, origin.g), e.occurred_at DESC
	LIMIT $4
	`

const affectedAreasSQL = `
	SELECT n.id, n.name, n.population,
	       count(*) AS event_count,
	       count(*) FILTER (WHERE e.severity >= 4) AS critical_count,
	       COALESCE(sum(e.severity * CASE WHEN ea.contains THEN 1.5 ELSE 1.0 END), 0)::float8 AS disruption_score,
	       COALESCE(ac.asset_count, 0) AS affected_assets,
	       COALESCE(mode() WITHIN GROUP (ORDER BY e.event_type), '') AS top_event_type,
	       max(e.occurred_at) AS latest_event_at,
	       ST_AsGeoJSON(n.geom)::jsonb AS boundary
	FROM neighborhoods n
	JOIN event_areas ea ON ea.neighborhood_id = n.id
	JOIN events e ON e.id = ea.event_id
	LEFT JOIN LATERAL (
	    SELECT count(DISTINCT ea2.asset_id) AS asset_count
	    FROM event_assets ea2
	    JOIN assets a2 ON a2.id = ea2.asset_id
	    JOIN events e2 ON e2.id = ea2.event_id
	    WHERE a2.neighborhood_id = n.id
	      AND e2.status = 'processed'
	      AND e2.tenant_id = $4
	      AND e2.occurred_at >= now() - make_interval(secs => $1)
	      AND e2.severity >= $2
	) ac ON true
	WHERE e.status = 'processed'
	  AND e.tenant_id = $4
	  AND e.occurred_at >= now() - make_interval(secs => $1)
	  AND e.severity >= $2
	GROUP BY n.id, n.name, n.population, n.geom, ac.asset_count
	ORDER BY disruption_score DESC, event_count DESC, n.name
	LIMIT $3
	`

const neighborhoodsSQL = `
	SELECT id, name, population, ST_AsGeoJSON(geom)::jsonb
	FROM neighborhoods
	ORDER BY name
	`

const assetsSQL = `
	SELECT id, name, asset_type, COALESCE(neighborhood_id, ''),
	       ST_Y(geom), ST_X(geom)
	FROM assets
	ORDER BY name
	LIMIT $1
	`

const upsertNeighborhoodSQL = `
	INSERT INTO neighborhoods (id, name, population, geom)
	VALUES ($1, $2, $3, ST_Multi(ST_SetSRID(ST_GeomFromGeoJSON($4), 4326)))
	ON CONFLICT (id) DO UPDATE
	SET name = EXCLUDED.name, population = EXCLUDED.population, geom = EXCLUDED.geom
	`

const upsertAssetSQL = `
	INSERT INTO assets (id, name, asset_type, neighborhood_id, geom)
	VALUES ($1, $2, $3, NULLIF($4, ''), ST_SetSRID(ST_MakePoint($6, $5), 4326))
	ON CONFLICT (id) DO UPDATE
	SET name = EXCLUDED.name, asset_type = EXCLUDED.asset_type,
	    neighborhood_id = EXCLUDED.neighborhood_id, geom = EXCLUDED.geom
	`

// NearbyEvents returns processed events within radiusM of a point.
func (s *Store) NearbyEvents(ctx context.Context, origin domain.Point, radiusM float64, limit int) ([]NearbyEvent, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, nearbySQL, origin.Latitude, origin.Longitude, radiusM, limit, TenantFromContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("nearby events: %w", err)
	}
	defer rows.Close()
	out := make([]NearbyEvent, 0, limit)
	for rows.Next() {
		var es eventScan
		var distance float64
		dest := append(es.dests(), &distance)
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("scan nearby event: %w", err)
		}
		event, err := es.toDomain()
		if err != nil {
			return nil, err
		}
		out = append(out, NearbyEvent{Event: event, DistanceM: distance})
	}
	return out, rows.Err()
}

// AffectedAreas ranks neighborhoods by recent event pressure.
func (s *Store) AffectedAreas(ctx context.Context, window time.Duration, minSeverity int, limit int) ([]AreaDisruption, error) {
	if limit <= 0 || limit > 200 {
		limit = 25
	}
	if minSeverity < 1 {
		minSeverity = 1
	}
	rows, err := s.pool.Query(ctx, affectedAreasSQL, window.Seconds(), minSeverity, limit, TenantFromContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("affected areas: %w", err)
	}
	defer rows.Close()
	out := make([]AreaDisruption, 0, limit)
	for rows.Next() {
		var (
			area     AreaDisruption
			latest   *time.Time
			boundary []byte
		)
		if err := rows.Scan(&area.NeighborhoodID, &area.Name, &area.Population,
			&area.EventCount, &area.CriticalCount, &area.DisruptionScore,
			&area.AffectedAssets, &area.TopEventType, &latest, &boundary); err != nil {
			return nil, fmt.Errorf("scan affected area: %w", err)
		}
		if latest != nil {
			utc := latest.UTC()
			area.LatestEventAt = &utc
		}
		area.Boundary = json.RawMessage(boundary)
		out = append(out, area)
	}
	return out, rows.Err()
}

// ListNeighborhoods returns every reference neighborhood.
func (s *Store) ListNeighborhoods(ctx context.Context) ([]Neighborhood, error) {
	rows, err := s.pool.Query(ctx, neighborhoodsSQL)
	if err != nil {
		return nil, fmt.Errorf("list neighborhoods: %w", err)
	}
	defer rows.Close()
	out := make([]Neighborhood, 0, 32)
	for rows.Next() {
		var n Neighborhood
		var boundary []byte
		if err := rows.Scan(&n.ID, &n.Name, &n.Population, &boundary); err != nil {
			return nil, fmt.Errorf("scan neighborhood: %w", err)
		}
		n.Boundary = json.RawMessage(boundary)
		out = append(out, n)
	}
	return out, rows.Err()
}

// UpsertNeighborhood inserts or replaces a neighborhood polygon from GeoJSON.
func (s *Store) UpsertNeighborhood(ctx context.Context, n Neighborhood, geoJSON []byte) error {
	if len(geoJSON) == 0 {
		return fmt.Errorf("neighborhood %s has no GeoJSON geometry", n.ID)
	}
	if _, err := s.pool.Exec(ctx, upsertNeighborhoodSQL, n.ID, n.Name, n.Population, string(geoJSON)); err != nil {
		return fmt.Errorf("upsert neighborhood %s: %w", n.ID, err)
	}
	return nil
}

// UpsertAsset inserts or replaces a point asset.
func (s *Store) UpsertAsset(ctx context.Context, a Asset) error {
	if _, err := s.pool.Exec(ctx, upsertAssetSQL, a.ID, a.Name, a.AssetType, a.NeighborhoodID, a.Location.Latitude, a.Location.Longitude); err != nil {
		return fmt.Errorf("upsert asset %s: %w", a.ID, err)
	}
	return nil
}

// ListAssets returns reference assets for tooling and tests.
func (s *Store) ListAssets(ctx context.Context, limit int) ([]Asset, error) {
	if limit <= 0 || limit > 5000 {
		limit = 500
	}
	rows, err := s.pool.Query(ctx, assetsSQL, limit)
	if err != nil {
		return nil, fmt.Errorf("list assets: %w", err)
	}
	defer rows.Close()
	out := make([]Asset, 0, limit)
	for rows.Next() {
		var a Asset
		if err := rows.Scan(&a.ID, &a.Name, &a.AssetType, &a.NeighborhoodID, &a.Location.Latitude, &a.Location.Longitude); err != nil {
			return nil, fmt.Errorf("scan asset: %w", err)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// NeighborhoodForPoint returns the neighborhood containing a point, if any.
func (s *Store) NeighborhoodForPoint(ctx context.Context, p domain.Point) (Neighborhood, error) {
	var n Neighborhood
	var boundary []byte
	err := s.pool.QueryRow(ctx, `
		SELECT id, name, population, ST_AsGeoJSON(geom)::jsonb
		FROM neighborhoods
		WHERE ST_Contains(geom, ST_SetSRID(ST_MakePoint($2, $1), 4326))
		LIMIT 1`, p.Latitude, p.Longitude).Scan(&n.ID, &n.Name, &n.Population, &boundary)
	if err != nil {
		return Neighborhood{}, fmt.Errorf("neighborhood for point: %w", err)
	}
	n.Boundary = json.RawMessage(boundary)
	return n, nil
}

// NeighborhoodGeometry is a validated neighborhood polygon for a catalog
// import. Geometry must be a WGS84 Polygon or MultiPolygon GeoJSON object.
type NeighborhoodGeometry struct {
	Neighborhood
	GeoJSON []byte
}

// ImportGeography upserts a complete reference catalog in one transaction.
// Existing features with the same IDs are updated; nothing is deleted.
func (s *Store) ImportGeography(ctx context.Context, neighborhoods []NeighborhoodGeometry, assets []Asset) (int, int, error) {
	if len(neighborhoods) == 0 && len(assets) == 0 {
		return 0, 0, fmt.Errorf("geography import is empty")
	}
	ids := make(map[string]bool, len(neighborhoods))
	names := make(map[string]bool, len(neighborhoods))
	for _, n := range neighborhoods {
		if n.ID == "" || n.Name == "" || n.Population <= 0 {
			return 0, 0, fmt.Errorf("neighborhood %q needs an id, name, and positive population", n.ID)
		}
		if ids[n.ID] {
			return 0, 0, fmt.Errorf("duplicate neighborhood id %q", n.ID)
		}
		if names[n.Name] {
			return 0, 0, fmt.Errorf("duplicate neighborhood name %q", n.Name)
		}
		ids[n.ID] = true
		names[n.Name] = true
	}
	assetsSeen := make(map[string]bool, len(assets))
	for _, a := range assets {
		if a.ID == "" || a.Name == "" || a.AssetType == "" {
			return 0, 0, fmt.Errorf("asset %q needs an id, name, and asset type", a.ID)
		}
		if assetsSeen[a.ID] {
			return 0, 0, fmt.Errorf("duplicate asset id %q", a.ID)
		}
		if math.IsNaN(a.Location.Latitude) || math.IsNaN(a.Location.Longitude) ||
			math.IsInf(a.Location.Latitude, 0) || math.IsInf(a.Location.Longitude, 0) ||
			a.Location.Latitude < -90 || a.Location.Latitude > 90 ||
			a.Location.Longitude < -180 || a.Location.Longitude > 180 {
			return 0, 0, fmt.Errorf("asset %q has coordinates outside WGS84 bounds", a.ID)
		}
		assetsSeen[a.ID] = true
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("begin geography import: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	for _, n := range neighborhoods {
		var geometryType string
		var valid, empty bool
		err := tx.QueryRow(ctx, `
			SELECT GeometryType(g), ST_IsValid(g), ST_IsEmpty(g)
			FROM (SELECT ST_SetSRID(ST_GeomFromGeoJSON($1), 4326) AS g) q
		`, string(n.GeoJSON)).Scan(&geometryType, &valid, &empty)
		if err != nil {
			return 0, 0, fmt.Errorf("validate neighborhood %s geometry: %w", n.ID, err)
		}
		if geometryType != "POLYGON" && geometryType != "MULTIPOLYGON" {
			return 0, 0, fmt.Errorf("neighborhood %s geometry is %s, want Polygon or MultiPolygon", n.ID, geometryType)
		}
		if empty || !valid {
			return 0, 0, fmt.Errorf("neighborhood %s geometry is empty or invalid", n.ID)
		}
		if _, err := tx.Exec(ctx, upsertNeighborhoodSQL, n.ID, n.Name, n.Population, string(n.GeoJSON)); err != nil {
			return 0, 0, fmt.Errorf("upsert neighborhood %s: %w", n.ID, err)
		}
	}
	for _, a := range assets {
		if _, err := tx.Exec(ctx, upsertAssetSQL, a.ID, a.Name, a.AssetType, a.NeighborhoodID, a.Location.Latitude, a.Location.Longitude); err != nil {
			return 0, 0, fmt.Errorf("upsert asset %s: %w", a.ID, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, 0, fmt.Errorf("commit geography import: %w", err)
	}
	return len(neighborhoods), len(assets), nil
}

// EventIDsForReplay is a helper used by tests.
func (s *Store) EventIDsForReplay(ctx context.Context, ids []uuid.UUID) ([]uuid.UUID, error) {
	rows, err := s.pool.Query(ctx, `SELECT id FROM events WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]uuid.UUID, 0, len(ids))
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}
