# Reference geography

AtlasStream enriches each event against a deployment-wide reference catalog:

- **Neighborhoods** are WGS84 (`EPSG:4326`) Polygon or MultiPolygon features.
  Their population is shown in the area-pressure panel.
- **Assets** are WGS84 points with one of the supported asset types:
  `transit_stop`, `substation`, `road_link`, `school`, `hospital`,
  `fire_station`, or `public_facility`.

Reference geography is shared by every tenant in one deployment. It is not
tenant-scoped. A deployment that needs different geography per customer should
run separate databases or add a tenant-scoped catalog as an extension.

## Bundled demo data

`go run ./cmd/seed` loads twelve Seattle neighborhoods and their assets. Those
fixtures exist for screenshots, integration tests, and the failure lab; they are
not required by the application. A production deployment should start with its
own catalog instead of loading the demo fixtures.

## Import format

The import command accepts two GeoJSON FeatureCollections. Every feature needs
an `id` (string or number, or `properties.id`) and these properties:

| Feature | Required properties | Geometry |
| --- | --- | --- |
| Neighborhood | `name`, positive integer `population` | `Polygon` or `MultiPolygon` |
| Asset | `name`, `asset_type`; optional `neighborhood_id` | `Point` |

Coordinates must be WGS84 longitude/latitude. A `crs` member is accepted only
when it names CRS84 or EPSG:4326. Polygon rings must be closed; invalid or
self-intersecting polygons are rejected by PostGIS. IDs must be unique within
each file, and neighborhood names must be unique across the catalog.

Example neighborhood file:

```json
{
  "type": "FeatureCollection",
  "features": [
    {
      "type": "Feature",
      "id": "capitol-hill",
      "properties": { "name": "Capitol Hill", "population": 32000 },
      "geometry": {
        "type": "Polygon",
        "coordinates": [[
          [-122.332, 47.618], [-122.315, 47.618],
          [-122.315, 47.632], [-122.332, 47.632], [-122.332, 47.618]
        ]]
      }
    }
  ]
}
```

Example asset file:

```json
{
  "type": "FeatureCollection",
  "features": [
    {
      "type": "Feature",
      "id": "capitol-hill-station",
      "properties": {
        "name": "Capitol Hill Station",
        "asset_type": "transit_stop",
        "neighborhood_id": "capitol-hill"
      },
      "geometry": { "type": "Point", "coordinates": [-122.322, 47.625] }
    }
  ]
}
```

## Import and update

Run the command against the same database configuration as the API:

```bash
export ATLAS_DATABASE_URL='postgres://atlas:atlas@localhost:5432/atlasstream?sslmode=disable'

go run ./cmd/atlasstream geo-import \
  --neighborhoods ./path/to/neighborhoods.geojson \
  --assets ./path/to/assets.geojson
```

`geo-import` applies pending migrations, validates the complete catalog, and
then upserts every feature in one transaction. A failure leaves the catalog
unchanged. Existing features with the same IDs are updated in place; features
not present in the file are not deleted. This makes repeatable import runs safe
and preserves historical `event_areas` and `event_assets` rows.

Use `--dry-run` to parse and validate files without opening PostgreSQL:

```bash
go run ./cmd/atlasstream geo-import \
  --neighborhoods ./path/to/neighborhoods.geojson --dry-run
```

Back up the database before the first import in a shared environment. Importing
a changed polygon does not recompute enrichment for events already processed;
replay those events if the new boundaries must apply to them.

## Enrichment semantics

When an event is processed:

- Every neighborhood intersecting the event's impact radius is recorded, with
  distance in metres and a `contains` flag when the event center is inside the
  polygon.
- Every asset inside the impact radius is recorded with its distance.
- Point events use a fixed per-event impact radius; line and polygon events are
  not modeled.

Events outside every imported neighborhood still process, but have no area
enrichment and do not appear in the area-pressure rollup. If the dashboard shows
an empty map, check that the catalog covers the event coordinates.
