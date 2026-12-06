package store

import (
	"context"
	"fmt"
	"time"

	"github.com/fetachino/atlasstream/internal/domain"
)

const latencySQL = `
	SELECT COALESCE(avg(ms), 0)::float8,
	       COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms), 0)::float8,
	       COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY ms), 0)::float8,
	       COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY ms), 0)::float8
	FROM (
	    SELECT extract(epoch FROM (processed_at - received_at)) * 1000 AS ms
	    FROM events
	    WHERE processed_at IS NOT NULL
	      AND tenant_id = $2
	      AND occurred_at >= now() - make_interval(secs => $1)
	) samples
	`

const throughputSQL = `
	SELECT date_trunc('minute', processed_at) AS minute, count(*)
	FROM events
	WHERE tenant_id = $1
	  AND processed_at >= now() - interval '30 minutes'
	GROUP BY 1
	ORDER BY 1
	`

const topAreasSQL = `
	SELECT n.id, n.name, count(*) AS event_count,
	       COALESCE(sum(e.severity * CASE WHEN ea.contains THEN 1.5 ELSE 1.0 END), 0)::float8 AS score
	FROM event_areas ea
	JOIN neighborhoods n ON n.id = ea.neighborhood_id
	JOIN events e ON e.id = ea.event_id
	WHERE e.status = 'processed'
	  AND e.tenant_id = $3
	  AND e.occurred_at >= now() - make_interval(secs => $1)
	GROUP BY n.id, n.name
	ORDER BY score DESC, event_count DESC, n.name
	LIMIT $2
	`

// MetricsSummary aggregates durable state for the dashboard operations panel.
func (s *Store) MetricsSummary(ctx context.Context, window time.Duration) (MetricsSummary, error) {
	if window <= 0 {
		window = 24 * time.Hour
	}
	seconds := window.Seconds()
	out := MetricsSummary{
		GeneratedAt:   time.Now().UTC(),
		WindowSeconds: int64(window.Seconds()),
		StatusCounts:  map[string]int64{},
		BySeverity:    map[string]int64{},
		ByType:        []TypeCount{},
		Throughput:    []ThroughputPoint{},
		TopAreas:      []AreaSummary{},
	}

	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE tenant_id = $1`, TenantFromContext(ctx)).Scan(&out.TotalEvents); err != nil {
		return MetricsSummary{}, fmt.Errorf("count events: %w", err)
	}

	statusRows, err := s.pool.Query(ctx, `SELECT status, count(*) FROM events WHERE tenant_id = $1 GROUP BY status`, TenantFromContext(ctx))
	if err != nil {
		return MetricsSummary{}, fmt.Errorf("status summary: %w", err)
	}
	for statusRows.Next() {
		var status string
		var count int64
		if err := statusRows.Scan(&status, &count); err != nil {
			statusRows.Close()
			return MetricsSummary{}, err
		}
		out.StatusCounts[status] = count
	}
	statusRows.Close()
	if err := statusRows.Err(); err != nil {
		return MetricsSummary{}, err
	}

	typeSQL := `
		SELECT event_type, count(*)
		FROM events
		WHERE tenant_id = $2
		  AND occurred_at >= now() - make_interval(secs => $1)
		GROUP BY event_type
		ORDER BY 2 DESC, 1`
	typeRows, err := s.pool.Query(ctx, typeSQL, seconds, TenantFromContext(ctx))
	if err != nil {
		return MetricsSummary{}, fmt.Errorf("type summary: %w", err)
	}
	for typeRows.Next() {
		var item TypeCount
		var typeStr string
		if err := typeRows.Scan(&typeStr, &item.Count); err != nil {
			typeRows.Close()
			return MetricsSummary{}, err
		}
		item.Type = domain.EventType(typeStr)
		out.ByType = append(out.ByType, item)
	}
	typeRows.Close()
	if err := typeRows.Err(); err != nil {
		return MetricsSummary{}, err
	}

	severitySQL := `
		SELECT severity, count(*)
		FROM events
		WHERE tenant_id = $2
		  AND occurred_at >= now() - make_interval(secs => $1)
		GROUP BY severity
		ORDER BY severity`
	severityRows, err := s.pool.Query(ctx, severitySQL, seconds, TenantFromContext(ctx))
	if err != nil {
		return MetricsSummary{}, fmt.Errorf("severity summary: %w", err)
	}
	for severityRows.Next() {
		var severity int
		var count int64
		if err := severityRows.Scan(&severity, &count); err != nil {
			severityRows.Close()
			return MetricsSummary{}, err
		}
		out.BySeverity[fmt.Sprintf("%d", severity)] = count
	}
	severityRows.Close()
	if err := severityRows.Err(); err != nil {
		return MetricsSummary{}, err
	}

	if err := s.pool.QueryRow(ctx, latencySQL, seconds, TenantFromContext(ctx)).Scan(
		&out.Latency.AverageMS, &out.Latency.P50MS, &out.Latency.P95MS, &out.Latency.P99MS); err != nil {
		return MetricsSummary{}, fmt.Errorf("latency summary: %w", err)
	}

	throughputRows, err := s.pool.Query(ctx, throughputSQL, TenantFromContext(ctx))
	if err != nil {
		return MetricsSummary{}, fmt.Errorf("throughput summary: %w", err)
	}
	for throughputRows.Next() {
		var point ThroughputPoint
		if err := throughputRows.Scan(&point.Minute, &point.Count); err != nil {
			throughputRows.Close()
			return MetricsSummary{}, err
		}
		point.Minute = point.Minute.UTC()
		out.Throughput = append(out.Throughput, point)
	}
	throughputRows.Close()
	if err := throughputRows.Err(); err != nil {
		return MetricsSummary{}, err
	}

	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE tenant_id = $1 AND status = 'dead_lettered'`, TenantFromContext(ctx)).Scan(&out.DeadLetteredTotal); err != nil {
		return MetricsSummary{}, fmt.Errorf("dead letter count: %w", err)
	}

	areaRows, err := s.pool.Query(ctx, topAreasSQL, seconds, 5, TenantFromContext(ctx))
	if err != nil {
		return MetricsSummary{}, fmt.Errorf("top areas: %w", err)
	}
	for areaRows.Next() {
		var area AreaSummary
		if err := areaRows.Scan(&area.NeighborhoodID, &area.Name, &area.EventCount, &area.DisruptionScore); err != nil {
			areaRows.Close()
			return MetricsSummary{}, err
		}
		out.TopAreas = append(out.TopAreas, area)
	}
	areaRows.Close()
	if err := areaRows.Err(); err != nil {
		return MetricsSummary{}, err
	}
	return out, nil
}
