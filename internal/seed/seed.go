package seed

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/domain"
	"github.com/fetachino/atlasstream/internal/store"
)

// Result reports how many records were inserted or already present.
type Result struct {
	Neighborhoods int
	Assets        int
	EventsCreated int
	EventsSkipped int
}

type geoJSONPolygon struct {
	Type        string        `json:"type"`
	Coordinates [][][]float64 `json:"coordinates"`
}

// Apply upserts reference data and inserts demo events as unpublished rows.
// The running server's reconciler publishes them, so seeding exercises the
// same outbox path used in production instead of writing processed rows.
func Apply(ctx context.Context, st *store.Store, eventCount int, log *slog.Logger) (Result, error) {
	result := Result{}
	for _, n := range Neighborhoods {
		ring := make([][]float64, 0, len(n.Ring))
		for _, point := range n.Ring {
			ring = append(ring, []float64{point[0], point[1]})
		}
		geom, err := json.Marshal(geoJSONPolygon{Type: "Polygon", Coordinates: [][][]float64{ring}})
		if err != nil {
			return result, fmt.Errorf("encode polygon %s: %w", n.ID, err)
		}
		if err := st.UpsertNeighborhood(ctx, store.Neighborhood{
			ID: n.ID, Name: n.Name, Population: n.Population,
		}, geom); err != nil {
			return result, err
		}
		result.Neighborhoods++
	}
	for _, a := range Assets {
		if err := st.UpsertAsset(ctx, store.Asset{
			ID: a.ID, Name: a.Name, AssetType: a.AssetType, NeighborhoodID: a.NeighborhoodID,
			Location: domain.Point{Latitude: a.Latitude, Longitude: a.Longitude},
		}); err != nil {
			return result, err
		}
		result.Assets++
	}
	if eventCount <= 0 {
		return result, nil
	}

	rng := rand.New(rand.NewPCG(20260214, 77))
	now := time.Now().UTC().Truncate(time.Second)
	for i := 0; i < eventCount; i++ {
		template := eventTemplates[i%len(eventTemplates)]
		neighborhood := Neighborhoods[(i*5)%len(Neighborhoods)]
		severity := 1 + int(rng.Float64()*5)
		if severity > 5 {
			severity = 5
		}
		location := jitterPoint(rng, neighborhood.Ring)
		occurredAt := now.Add(-time.Duration(i+1) * 10 * time.Minute)
		// Seed rows are backfilled now, so processing latency stays realistic.
		receivedAt := now
		event := domain.Event{
			ID:           uuid.NewSHA1(uuid.NameSpaceURL, []byte(fmt.Sprintf("atlasstream-seed-event-%03d", i))),
			Type:         domain.EventType(template.Type),
			Source:       "seed",
			Severity:     severity,
			Description:  template.Descriptions[i%len(template.Descriptions)],
			Location:     location,
			OccurredAt:   occurredAt,
			ReceivedAt:   receivedAt,
			ImpactRadius: domain.ImpactRadiusMeters(domain.EventType(template.Type), severity),
			Attributes: map[string]json.RawMessage{
				"seed": json.RawMessage("true"),
			},
		}
		created, err := st.CreateEvent(ctx, event)
		if err != nil {
			return result, fmt.Errorf("insert seed event %s: %w", event.ID, err)
		}
		if created {
			result.EventsCreated++
		} else {
			result.EventsSkipped++
		}
	}
	if log != nil {
		log.Info("seed data applied",
			"neighborhoods", result.Neighborhoods,
			"assets", result.Assets,
			"events_created", result.EventsCreated,
			"events_skipped", result.EventsSkipped,
		)
	}
	return result, nil
}

// jitterPoint returns a point inside the polygon's bounding box, offset from
// the centroid by a small random amount.
func jitterPoint(rng *rand.Rand, ring [][2]float64) domain.Point {
	minLon, minLat := ring[0][0], ring[0][1]
	maxLon, maxLat := ring[0][0], ring[0][1]
	for _, p := range ring {
		if p[0] < minLon {
			minLon = p[0]
		}
		if p[0] > maxLon {
			maxLon = p[0]
		}
		if p[1] < minLat {
			minLat = p[1]
		}
		if p[1] > maxLat {
			maxLat = p[1]
		}
	}
	lon := minLon + (maxLon-minLon)*(0.2+0.6*rng.Float64())
	lat := minLat + (maxLat-minLat)*(0.2+0.6*rng.Float64())
	return domain.Point{Latitude: lat, Longitude: lon}
}
