package store

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/fetachino/atlasstream/internal/domain"
)

const eventColumns = `e.id, e.tenant_id, e.event_type, e.source, e.severity, e.description,
	ST_Y(e.geom), ST_X(e.geom), e.status, e.attempts, e.impact_radius_m,
	e.attributes, COALESCE(e.last_error, ''), e.occurred_at, e.received_at,
	e.published_at, e.processed_at, e.created_at, e.updated_at`

type rowScanner interface {
	Scan(dest ...any) error
}

type eventScan struct {
	event     domain.Event
	typeStr   string
	statusStr string
	attrs     []byte
	published *time.Time
	processed *time.Time
}

func (s *eventScan) dests() []any {
	return []any{
		&s.event.ID, &s.event.TenantID, &s.typeStr, &s.event.Source, &s.event.Severity, &s.event.Description,
		&s.event.Location.Latitude, &s.event.Location.Longitude, &s.statusStr, &s.event.Attempts, &s.event.ImpactRadius,
		&s.attrs, &s.event.LastError, &s.event.OccurredAt, &s.event.ReceivedAt,
		&s.published, &s.processed, &s.event.CreatedAt, &s.event.UpdatedAt,
	}
}

func (s *eventScan) toDomain() (domain.Event, error) {
	e := s.event
	e.Type = domain.EventType(s.typeStr)
	e.Status = domain.Status(s.statusStr)
	e.PublishedAt = s.published
	e.ProcessedAt = s.processed
	if len(s.attrs) > 0 && string(s.attrs) != "{}" {
		if err := json.Unmarshal(s.attrs, &e.Attributes); err != nil {
			return domain.Event{}, fmt.Errorf("decode attributes: %w", err)
		}
	}
	// pgx decodes timestamptz in the process local zone; normalize to UTC so
	// API responses are consistent across machines.
	e.OccurredAt = e.OccurredAt.UTC()
	e.ReceivedAt = e.ReceivedAt.UTC()
	e.CreatedAt = e.CreatedAt.UTC()
	e.UpdatedAt = e.UpdatedAt.UTC()
	if e.PublishedAt != nil {
		published := e.PublishedAt.UTC()
		e.PublishedAt = &published
	}
	if e.ProcessedAt != nil {
		processed := e.ProcessedAt.UTC()
		e.ProcessedAt = &processed
	}
	return e, nil
}

func scanEvent(row rowScanner) (domain.Event, error) {
	var es eventScan
	if err := row.Scan(es.dests()...); err != nil {
		return domain.Event{}, err
	}
	return es.toDomain()
}

// CreateEvent inserts an event. It returns false when the event ID already
// exists, which makes ingestion idempotent.
func (s *Store) CreateEvent(ctx context.Context, e domain.Event) (bool, error) {
	attrs, err := marshalAttributes(e.Attributes)
	if err != nil {
		return false, err
	}
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO events (
		    id, tenant_id, api_key_name, event_type, source, severity, description, geom, status, attempts,
		    impact_radius_m, attributes, occurred_at, received_at
		) VALUES (
		    $1, $2, $3, $4, $5, $6, $7,
		    ST_SetSRID(ST_MakePoint($9, $8), 4326),
		    $10, $11, $12, $13, $14, $15
		) ON CONFLICT (id) DO NOTHING`,
		e.ID, TenantFromContext(ctx), e.APIKeyName, string(e.Type), e.Source, e.Severity, e.Description,
		e.Location.Latitude, e.Location.Longitude,
		string(domain.StatusAccepted), 0, e.ImpactRadius, attrs, e.OccurredAt, e.ReceivedAt,
	)
	if err != nil {
		return false, fmt.Errorf("insert event: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func marshalAttributes(attrs map[string]json.RawMessage) ([]byte, error) {
	if len(attrs) == 0 {
		return []byte("{}"), nil
	}
	raw, err := json.Marshal(attrs)
	if err != nil {
		return nil, fmt.Errorf("encode attributes: %w", err)
	}
	return raw, nil
}

// CountEventsSinceForKey counts events admitted by one API key in the current
// tenant at or after the supplied instant. It enforces per-key daily ingest
// quotas without allowing another key in the same tenant to consume them.
func (s *Store) CountEventsSinceForKey(ctx context.Context, keyName string, since time.Time) (int64, error) {
	var count int64
	err := s.pool.QueryRow(ctx, `
		SELECT count(*) FROM events
		WHERE tenant_id = $1 AND api_key_name = $2 AND received_at >= $3`,
		TenantFromContext(ctx), keyName, since).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count events for API key: %w", err)
	}
	return count, nil
}

// GetEvent loads one event by ID.
func (s *Store) GetEvent(ctx context.Context, id uuid.UUID) (domain.Event, error) {
	row := s.pool.QueryRow(ctx, `SELECT `+eventColumns+` FROM events e WHERE e.id = $1 AND e.tenant_id = $2`, id, TenantFromContext(ctx))
	event, err := scanEvent(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Event{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Event{}, fmt.Errorf("get event: %w", err)
	}
	return event, nil
}

// MarkPublished records that an event was handed to JetStream.
func (s *Store) MarkPublished(ctx context.Context, id uuid.UUID, at time.Time) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE events SET published_at = $2, updated_at = now()
		WHERE id = $1 AND published_at IS NULL`, id, at)
	if err != nil {
		return fmt.Errorf("mark published: %w", err)
	}
	return nil
}

// ListUnpublished returns events that were durably accepted but never confirmed
// as published to JetStream. The reconciler replays them.
func (s *Store) ListUnpublished(ctx context.Context, olderThan time.Time, limit int) ([]domain.Event, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+eventColumns+` FROM events e
		WHERE e.published_at IS NULL AND e.received_at < $1
		ORDER BY e.received_at ASC
		LIMIT $2`, olderThan, limit)
	if err != nil {
		return nil, fmt.Errorf("list unpublished: %w", err)
	}
	defer rows.Close()
	var out []domain.Event
	for rows.Next() {
		e, err := scanEvent(rows)
		if err != nil {
			return nil, fmt.Errorf("scan unpublished event: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// ListEvents returns a page of events ordered by occurrence time descending.
// The returned cursor is empty when no further page exists.
func (s *Store) ListEvents(ctx context.Context, f EventFilter) ([]EventListItem, string, error) {
	limit := f.Limit
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	c := &conditions{}
	c.add("e.tenant_id = $%d", TenantFromContext(ctx))
	if len(f.Types) > 0 {
		c.add("e.event_type = ANY($%d)", eventTypeStrings(f.Types))
	}
	if f.Source != "" {
		c.add("e.source = $%d", f.Source)
	}
	if len(f.Statuses) > 0 {
		c.add("e.status = ANY($%d)", statusStrings(f.Statuses))
	}
	if f.MinSeverity > 0 {
		c.add("e.severity >= $%d", f.MinSeverity)
	}
	if f.Since != nil {
		c.add("e.occurred_at >= $%d", *f.Since)
	}
	if f.Until != nil {
		c.add("e.occurred_at <= $%d", *f.Until)
	}
	if f.BBox != nil {
		c.add("e.geom_3857 && ST_Transform(ST_MakeEnvelope($%d, $%d, $%d, $%d, 4326), 3857)",
			f.BBox.MinLon, f.BBox.MinLat, f.BBox.MaxLon, f.BBox.MaxLat)
	}
	if f.NeighborhoodID != "" {
		c.add("EXISTS (SELECT 1 FROM event_areas ea2 WHERE ea2.event_id = e.id AND ea2.neighborhood_id = $%d)", f.NeighborhoodID)
	}
	if f.Cursor != "" {
		at, id, err := decodeCursor(f.Cursor)
		if err != nil {
			return nil, "", err
		}
		c.add("(e.occurred_at, e.id) < ($%d::timestamptz, $%d::uuid)", at, id)
	}
	c.args = append(c.args, limit+1)

	query := `SELECT ` + eventColumns + `,
		COALESCE((
		    SELECT jsonb_agg(jsonb_build_object(
		        'neighborhood_id', n.id, 'name', n.name,
		        'distance_m', ea.distance_m, 'contains', ea.contains
		    ) ORDER BY ea.distance_m, n.name)
		    FROM event_areas ea JOIN neighborhoods n ON n.id = ea.neighborhood_id
		    WHERE ea.event_id = e.id
		), '[]'::jsonb) AS areas,
		(SELECT count(*) FROM event_assets x WHERE x.event_id = e.id) AS asset_count
		FROM events e
		` + c.where() + `
		ORDER BY e.occurred_at DESC, e.id DESC
		LIMIT $` + fmt.Sprint(len(c.args))

	rows, err := s.pool.Query(ctx, query, c.args...)
	if err != nil {
		return nil, "", fmt.Errorf("list events: %w", err)
	}
	defer rows.Close()

	items := make([]EventListItem, 0, limit)
	for rows.Next() {
		var es eventScan
		var areasRaw []byte
		var assetCount int
		dest := append(es.dests(), &areasRaw, &assetCount)
		if err := rows.Scan(dest...); err != nil {
			return nil, "", fmt.Errorf("scan event list: %w", err)
		}
		event, err := es.toDomain()
		if err != nil {
			return nil, "", err
		}
		item := EventListItem{Event: event, AffectedAssetCount: assetCount}
		item.AffectedAreas = []domain.AreaImpact{}
		if len(areasRaw) > 0 {
			if err := json.Unmarshal(areasRaw, &item.AffectedAreas); err != nil {
				return nil, "", fmt.Errorf("decode affected areas: %w", err)
			}
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}

	var next string
	if len(items) > limit {
		items = items[:limit]
		last := items[limit-1]
		next = encodeCursor(last.OccurredAt, last.ID)
	}
	return items, next, nil
}

type conditions struct {
	args    []any
	clauses []string
}

func (c *conditions) add(clause string, args ...any) {
	positionals := make([]any, len(args))
	for i, arg := range args {
		c.args = append(c.args, arg)
		positionals[i] = len(c.args)
	}
	formatted := fmt.Sprintf(clause, positionals...)
	c.clauses = append(c.clauses, formatted)
}

func (c *conditions) where() string {
	if len(c.clauses) == 0 {
		return ""
	}
	return "WHERE " + strings.Join(c.clauses, " AND ")
}

func eventTypeStrings(types []domain.EventType) []string {
	out := make([]string, len(types))
	for i, t := range types {
		out[i] = string(t)
	}
	return out
}

func statusStrings(statuses []domain.Status) []string {
	out := make([]string, len(statuses))
	for i, s := range statuses {
		out[i] = string(s)
	}
	return out
}

func encodeCursor(at time.Time, id uuid.UUID) string {
	raw := at.UTC().Format(time.RFC3339Nano) + "|" + id.String()
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeCursor(cursor string) (time.Time, uuid.UUID, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return time.Time{}, uuid.Nil, ErrInvalidCursor
	}
	parts := strings.SplitN(string(raw), "|", 2)
	if len(parts) != 2 {
		return time.Time{}, uuid.Nil, ErrInvalidCursor
	}
	at, err := time.Parse(time.RFC3339Nano, parts[0])
	if err != nil {
		return time.Time{}, uuid.Nil, ErrInvalidCursor
	}
	id, err := uuid.Parse(parts[1])
	if err != nil {
		return time.Time{}, uuid.Nil, ErrInvalidCursor
	}
	return at, id, nil
}

var _ = sql.ErrNoRows
