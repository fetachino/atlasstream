-- AtlasStream core schema. WGS84 (SRID 4326) is the canonical storage CRS;
-- every geometry also has a generated Web Mercator (SRID 3857) column so that
-- distance queries use metres and stay index-backed.

CREATE EXTENSION IF NOT EXISTS postgis;

CREATE TABLE neighborhoods (
    id            text PRIMARY KEY,
    name          text NOT NULL UNIQUE,
    population    integer NOT NULL CHECK (population > 0),
    geom          geometry(MultiPolygon, 4326) NOT NULL,
    geom_3857     geometry(MultiPolygon, 3857)
                  GENERATED ALWAYS AS (ST_Transform(geom, 3857)) STORED,
    created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX neighborhoods_geom_3857_gix ON neighborhoods USING GIST (geom_3857);
CREATE INDEX neighborhoods_geom_gix ON neighborhoods USING GIST (geom);

CREATE TABLE assets (
    id             text PRIMARY KEY,
    name           text NOT NULL,
    asset_type     text NOT NULL CHECK (asset_type IN (
                       'transit_stop', 'substation', 'road_link', 'school',
                       'hospital', 'fire_station', 'public_facility')),
    neighborhood_id text REFERENCES neighborhoods(id) ON DELETE SET NULL,
    geom           geometry(Point, 4326) NOT NULL,
    geom_3857      geometry(Point, 3857)
                   GENERATED ALWAYS AS (ST_Transform(geom, 3857)) STORED,
    created_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX assets_geom_3857_gix ON assets USING GIST (geom_3857);
CREATE INDEX assets_neighborhood_idx ON assets (neighborhood_id);
CREATE INDEX assets_type_idx ON assets (asset_type);

CREATE TABLE events (
    id              uuid PRIMARY KEY,
    event_type      text NOT NULL,
    source          text NOT NULL,
    severity        smallint NOT NULL CHECK (severity BETWEEN 1 AND 5),
    description     text NOT NULL CHECK (length(description) > 0),
    geom            geometry(Point, 4326) NOT NULL,
    geom_3857       geometry(Point, 3857)
                    GENERATED ALWAYS AS (ST_Transform(geom, 3857)) STORED,
    status          text NOT NULL DEFAULT 'accepted'
                    CHECK (status IN ('accepted', 'processing', 'processed', 'failed', 'dead_lettered')),
    attempts        integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    impact_radius_m integer NOT NULL CHECK (impact_radius_m BETWEEN 0 AND 5000),
    attributes      jsonb NOT NULL DEFAULT '{}'::jsonb,
    last_error      text,
    occurred_at     timestamptz NOT NULL,
    received_at     timestamptz NOT NULL DEFAULT now(),
    published_at    timestamptz,
    processed_at    timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX events_geom_3857_gix ON events USING GIST (geom_3857);
CREATE INDEX events_occurred_idx ON events (occurred_at DESC, id DESC);
CREATE INDEX events_received_idx ON events (received_at DESC, id DESC);
CREATE INDEX events_status_idx ON events (status, received_at DESC);
CREATE INDEX events_type_idx ON events (event_type, occurred_at DESC);
CREATE INDEX events_severity_idx ON events (severity);
CREATE INDEX events_unpublished_idx ON events (received_at) WHERE published_at IS NULL;

CREATE TABLE event_areas (
    event_id        uuid NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    neighborhood_id text NOT NULL REFERENCES neighborhoods(id) ON DELETE CASCADE,
    distance_m      double precision NOT NULL CHECK (distance_m >= 0),
    contains        boolean NOT NULL,
    PRIMARY KEY (event_id, neighborhood_id)
);

CREATE INDEX event_areas_neighborhood_idx ON event_areas (neighborhood_id);

CREATE TABLE event_assets (
    event_id   uuid NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    asset_id   text NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
    distance_m double precision NOT NULL CHECK (distance_m >= 0),
    PRIMARY KEY (event_id, asset_id)
);

CREATE INDEX event_assets_asset_idx ON event_assets (asset_id);

CREATE TABLE dead_letters (
    id         bigserial PRIMARY KEY,
    event_id   uuid NOT NULL,
    subject    text NOT NULL,
    reason     text NOT NULL,
    attempts   integer NOT NULL CHECK (attempts >= 0),
    payload    jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX dead_letters_event_idx ON dead_letters (event_id);
CREATE INDEX dead_letters_created_idx ON dead_letters (created_at DESC);
