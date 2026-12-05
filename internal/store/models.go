package store

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/fetachino/atlasstream/internal/domain"
)

// ErrInvalidCursor indicates a pagination cursor that cannot be decoded.
var ErrInvalidCursor = errors.New("invalid cursor")

// BBox is a WGS84 bounding box in degrees.
type BBox struct {
	MinLon float64 `json:"min_lon"`
	MinLat float64 `json:"min_lat"`
	MaxLon float64 `json:"max_lon"`
	MaxLat float64 `json:"max_lat"`
}

// Valid checks ordering and WGS84 bounds.
func (b BBox) Valid() bool {
	return b.MinLon >= -180 && b.MaxLon <= 180 && b.MinLon < b.MaxLon &&
		b.MinLat >= -90 && b.MaxLat <= 90 && b.MinLat < b.MaxLat
}

// EventFilter describes the supported filters for listing events.
type EventFilter struct {
	Types          []domain.EventType `json:"types"`
	Source         string             `json:"source"`
	Statuses       []domain.Status    `json:"statuses"`
	MinSeverity    int                `json:"min_severity"`
	Since          *time.Time         `json:"since"`
	Until          *time.Time         `json:"until"`
	BBox           *BBox              `json:"bbox"`
	NeighborhoodID string             `json:"neighborhood_id"`
	Limit          int                `json:"limit"`
	Cursor         string             `json:"cursor"`
}

// EventListItem is an event plus the affected-area context needed by the list
// endpoint and the dashboard.
type EventListItem struct {
	domain.Event
	AffectedAreas      []domain.AreaImpact `json:"affected_areas"`
	AffectedAssetCount int                 `json:"affected_asset_count"`
}

// NearbyEvent is an event and its distance from a query origin.
type NearbyEvent struct {
	Event     domain.Event `json:"event"`
	DistanceM float64      `json:"distance_m"`
}

// Neighborhood is a reference polygon used for spatial enrichment.
type Neighborhood struct {
	ID         string          `json:"id"`
	Name       string          `json:"name"`
	Population int             `json:"population"`
	Boundary   json.RawMessage `json:"boundary"`
}

// Asset is a point infrastructure asset (transit stop, substation, school...).
type Asset struct {
	ID             string       `json:"id"`
	Name           string       `json:"name"`
	AssetType      string       `json:"asset_type"`
	NeighborhoodID string       `json:"neighborhood_id,omitempty"`
	Location       domain.Point `json:"location"`
}

// AreaDisruption aggregates event pressure on a neighborhood.
type AreaDisruption struct {
	NeighborhoodID  string          `json:"neighborhood_id"`
	Name            string          `json:"name"`
	Population      int             `json:"population"`
	EventCount      int64           `json:"event_count"`
	CriticalCount   int64           `json:"critical_count"`
	DisruptionScore float64         `json:"disruption_score"`
	AffectedAssets  int64           `json:"affected_assets"`
	TopEventType    string          `json:"top_event_type"`
	LatestEventAt   *time.Time      `json:"latest_event_at,omitempty"`
	Boundary        json.RawMessage `json:"boundary"`
}

// TypeCount is an event count grouped by type.
type TypeCount struct {
	Type  domain.EventType `json:"type"`
	Count int64            `json:"count"`
}

// LatencyStats summarises processing latency in milliseconds.
type LatencyStats struct {
	AverageMS float64 `json:"average_ms"`
	P50MS     float64 `json:"p50_ms"`
	P95MS     float64 `json:"p95_ms"`
	P99MS     float64 `json:"p99_ms"`
}

// ThroughputPoint is the number of events processed in one minute.
type ThroughputPoint struct {
	Minute time.Time `json:"minute"`
	Count  int64     `json:"count"`
}

// AreaSummary is a compact affected-area record for the metrics summary.
type AreaSummary struct {
	NeighborhoodID  string  `json:"neighborhood_id"`
	Name            string  `json:"name"`
	EventCount      int64   `json:"event_count"`
	DisruptionScore float64 `json:"disruption_score"`
}

// MetricsSummary is the operational snapshot served to the dashboard. It is
// computed from the database so it reflects durable state rather than
// in-process counters.
type MetricsSummary struct {
	GeneratedAt        time.Time         `json:"generated_at"`
	WindowSeconds      int64             `json:"window_seconds"`
	TotalEvents        int64             `json:"total_events"`
	StatusCounts       map[string]int64  `json:"status_counts"`
	ByType             []TypeCount       `json:"by_type"`
	BySeverity         map[string]int64  `json:"by_severity"`
	Latency            LatencyStats      `json:"processing_latency_ms"`
	Throughput         []ThroughputPoint `json:"throughput_last_30m"`
	DeadLetteredTotal  int64             `json:"dead_lettered_total"`
	TopAreas           []AreaSummary     `json:"top_areas"`
}

// ReplayFilter selects stored events to republish through the pipeline.
type ReplayFilter struct {
	EventIDs []string
	Types    []domain.EventType
	Since    *time.Time
	Until    *time.Time
	Limit    int
}
