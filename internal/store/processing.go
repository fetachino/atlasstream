package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/fetachino/atlasstream/internal/domain"
)

const beginProcessingSQL = `
	UPDATE events e
	SET status = 'processing', attempts = GREATEST(e.attempts, $2), updated_at = now()
	WHERE e.id = $1 AND e.status IN ('accepted', 'failed', 'processing')
`

const fillAreasSQL = `
	INSERT INTO event_areas (event_id, neighborhood_id, distance_m, contains)
	SELECT e.id, n.id,
	       ST_Distance(n.geom_3857, e.geom_3857),
	       ST_Contains(n.geom_3857, e.geom_3857)
	FROM events e
	JOIN neighborhoods n ON ST_DWithin(n.geom_3857, e.geom_3857, e.impact_radius_m)
	WHERE e.id = $1
	ON CONFLICT (event_id, neighborhood_id) DO UPDATE
	SET distance_m = EXCLUDED.distance_m, contains = EXCLUDED.contains`

const fillAssetsSQL = `
	INSERT INTO event_assets (event_id, asset_id, distance_m)
	SELECT e.id, a.id, ST_Distance(a.geom_3857, e.geom_3857)
	FROM events e
	JOIN assets a ON ST_DWithin(a.geom_3857, e.geom_3857, e.impact_radius_m)
	WHERE e.id = $1
	ON CONFLICT (event_id, asset_id) DO UPDATE SET distance_m = EXCLUDED.distance_m`

const loadAreasSQL = `
	SELECT ea.neighborhood_id, n.name, ea.distance_m, ea.contains
	FROM event_areas ea
	JOIN neighborhoods n ON n.id = ea.neighborhood_id
	WHERE ea.event_id = $1
	ORDER BY ea.contains DESC, ea.distance_m, n.name`

const loadAssetsSQL = `
	SELECT ea.asset_id, a.name, a.asset_type, ea.distance_m
	FROM event_assets ea
	JOIN assets a ON a.id = ea.asset_id
	WHERE ea.event_id = $1
	ORDER BY ea.distance_m, a.name
	LIMIT 100`

const insertDeadLetterSQL = `
	INSERT INTO dead_letters (event_id, tenant_id, subject, reason, attempts, payload)
	VALUES ($1, (SELECT tenant_id FROM events WHERE id = $1), $2, $3, $4, $5)
	ON CONFLICT (event_id) DO UPDATE
	SET reason = EXCLUDED.reason, attempts = EXCLUDED.attempts, payload = EXCLUDED.payload`

// BeginProcessing claims an event for processing. Terminal events return
// ErrAlreadyProcessed so duplicate deliveries can be acknowledged without
// redoing work. Missing events return domain.ErrNotFound.
func (s *Store) BeginProcessing(ctx context.Context, id uuid.UUID, attempts int) (domain.Event, error) {
	row := s.pool.QueryRow(ctx, beginProcessingSQL+" RETURNING "+eventColumns, id, attempts)
	event, err := scanEvent(row)
	if err == nil {
		return event, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return domain.Event{}, fmt.Errorf("begin processing: %w", err)
	}

	var status string
	err = s.pool.QueryRow(ctx, `SELECT status FROM events WHERE id = $1`, id).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Event{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Event{}, fmt.Errorf("read event status: %w", err)
	}
	if domain.Status(status) == domain.StatusProcessed || domain.Status(status) == domain.StatusDeadLettered {
		return domain.Event{}, domain.ErrAlreadyProcessed
	}
	return domain.Event{}, fmt.Errorf("event %s is in unexpected status %q", id, status)
}

// CompleteProcessing performs spatial enrichment and marks the event processed
// atomically. Re-running it for the same event replaces enrichment rows, which
// makes redelivery and explicit replay idempotent.
func (s *Store) CompleteProcessing(ctx context.Context, id uuid.UUID, attempts int) (domain.Enrichment, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.Enrichment{}, fmt.Errorf("begin enrichment transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `DELETE FROM event_areas WHERE event_id = $1`, id); err != nil {
		return domain.Enrichment{}, fmt.Errorf("clear event areas: %w", err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM event_assets WHERE event_id = $1`, id); err != nil {
		return domain.Enrichment{}, fmt.Errorf("clear event assets: %w", err)
	}
	if _, err := tx.Exec(ctx, fillAreasSQL, id); err != nil {
		return domain.Enrichment{}, fmt.Errorf("enrich event areas: %w", err)
	}
	if _, err := tx.Exec(ctx, fillAssetsSQL, id); err != nil {
		return domain.Enrichment{}, fmt.Errorf("enrich event assets: %w", err)
	}

	tag, err := tx.Exec(ctx, `
		UPDATE events
		SET status = 'processed', processed_at = now(), updated_at = now(),
		    attempts = GREATEST(attempts, $2), last_error = NULL
		WHERE id = $1`, id, attempts)
	if err != nil {
		return domain.Enrichment{}, fmt.Errorf("mark event processed: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.Enrichment{}, domain.ErrNotFound
	}

	enrichment, err := loadEnrichment(ctx, tx, id)
	if err != nil {
		return domain.Enrichment{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Enrichment{}, fmt.Errorf("commit enrichment: %w", err)
	}
	return enrichment, nil
}

type queryer interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func loadEnrichment(ctx context.Context, q queryer, id uuid.UUID) (domain.Enrichment, error) {
	out := domain.Enrichment{Neighborhoods: []domain.AreaImpact{}, Assets: []domain.AssetImpact{}}

	areaRows, err := q.Query(ctx, loadAreasSQL, id)
	if err != nil {
		return domain.Enrichment{}, fmt.Errorf("load affected areas: %w", err)
	}
	defer areaRows.Close()
	for areaRows.Next() {
		var area domain.AreaImpact
		if err := areaRows.Scan(&area.NeighborhoodID, &area.Name, &area.DistanceM, &area.Contains); err != nil {
			return domain.Enrichment{}, fmt.Errorf("scan affected area: %w", err)
		}
		out.Neighborhoods = append(out.Neighborhoods, area)
	}
	if err := areaRows.Err(); err != nil {
		return domain.Enrichment{}, err
	}

	assetRows, err := q.Query(ctx, loadAssetsSQL, id)
	if err != nil {
		return domain.Enrichment{}, fmt.Errorf("load affected assets: %w", err)
	}
	defer assetRows.Close()
	for assetRows.Next() {
		var asset domain.AssetImpact
		if err := assetRows.Scan(&asset.AssetID, &asset.Name, &asset.AssetType, &asset.DistanceM); err != nil {
			return domain.Enrichment{}, fmt.Errorf("scan affected asset: %w", err)
		}
		out.Assets = append(out.Assets, asset)
	}
	return out, assetRows.Err()
}

// GetEnrichment loads the enrichment rows for an event.
func (s *Store) GetEnrichment(ctx context.Context, id uuid.UUID) (domain.Enrichment, error) {
	if _, err := s.GetEvent(ctx, id); err != nil {
		return domain.Enrichment{}, err
	}
	return loadEnrichment(ctx, s.pool, id)
}

// FailProcessing records a retryable failure on the event.
func (s *Store) FailProcessing(ctx context.Context, id uuid.UUID, attempts int, reason string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE events
		SET status = 'failed', attempts = GREATEST(attempts, $2), last_error = $3, updated_at = now()
		WHERE id = $1 AND status NOT IN ('processed', 'dead_lettered')`, id, attempts, reason)
	if err != nil {
		return fmt.Errorf("record processing failure: %w", err)
	}
	return nil
}

// RecordDeadLetter persists the dead-letter record and moves the event to its
// terminal state in one transaction. The JetStream dead-letter publish happens
// before this call so the payload exists in both places.
func (s *Store) RecordDeadLetter(ctx context.Context, dl domain.DeadLetter) error {
	payload := dl.Payload
	if len(payload) == 0 {
		payload = json.RawMessage("{}")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin dead letter transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, insertDeadLetterSQL, dl.EventID, dl.Subject, dl.Reason, dl.Attempts, []byte(payload)); err != nil {
		return fmt.Errorf("insert dead letter: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE events
		SET status = 'dead_lettered', last_error = $2, attempts = GREATEST(attempts, $3), updated_at = now()
		WHERE id = $1`, dl.EventID, dl.Reason, dl.Attempts); err != nil {
		return fmt.Errorf("mark event dead lettered: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit dead letter: %w", err)
	}
	return nil
}

// StatusCounts returns event counts per status.
func (s *Store) StatusCounts(ctx context.Context) (map[domain.Status]int64, error) {
	rows, err := s.pool.Query(ctx, `SELECT status, count(*) FROM events WHERE tenant_id = $1 GROUP BY status`, TenantFromContext(ctx))
	if err != nil {
		return nil, fmt.Errorf("status counts: %w", err)
	}
	defer rows.Close()
	out := map[domain.Status]int64{}
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			return nil, err
		}
		out[domain.Status(status)] = count
	}
	return out, rows.Err()
}

func resetEvents(ctx context.Context, tx pgx.Tx, ids []uuid.UUID) error {
	if len(ids) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `DELETE FROM event_areas WHERE event_id = ANY($1)`, ids); err != nil {
		return fmt.Errorf("clear replay areas: %w", err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM event_assets WHERE event_id = ANY($1)`, ids); err != nil {
		return fmt.Errorf("clear replay assets: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE events SET status = 'accepted', attempts = 0, processed_at = NULL,
		    published_at = NULL, last_error = NULL, updated_at = now()
		WHERE id = ANY($1)`, ids); err != nil {
		return fmt.Errorf("reset replay events: %w", err)
	}
	return nil
}

// PrepareReplay selects stored events, clears their enrichment, and resets them
// so they can be republished through the normal pipeline. It returns the events
// to publish. Rows are locked with SKIP LOCKED so concurrent replays do not
// select the same events.
func (s *Store) PrepareReplay(ctx context.Context, f ReplayFilter) ([]domain.Event, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin replay: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	c := &conditions{}
	c.clauses = append(c.clauses, "e.status IN ('processed', 'failed', 'dead_lettered')")
	if len(f.EventIDs) > 0 {
		c.add("e.id::text = ANY($%d)", f.EventIDs)
	}
	if len(f.Types) > 0 {
		c.add("e.event_type = ANY($%d)", eventTypeStrings(f.Types))
	}
	if f.Since != nil {
		c.add("e.occurred_at >= $%d", *f.Since)
	}
	if f.Until != nil {
		c.add("e.occurred_at <= $%d", *f.Until)
	}
	c.args = append(c.args, limit)

	selectSQL := `SELECT e.id FROM events e ` + c.where() + ` ORDER BY e.occurred_at DESC FOR UPDATE SKIP LOCKED LIMIT $` + fmt.Sprint(len(c.args))
	rows, err := tx.Query(ctx, selectSQL, c.args...)
	if err != nil {
		return nil, fmt.Errorf("select replay events: %w", err)
	}
	ids := make([]uuid.UUID, 0, limit)
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return []domain.Event{}, tx.Commit(ctx)
	}
	if err := resetEvents(ctx, tx, ids); err != nil {
		return nil, err
	}

	eventRows, err := tx.Query(ctx, `SELECT `+eventColumns+` FROM events e WHERE e.id = ANY($1) ORDER BY e.occurred_at DESC`, ids)
	if err != nil {
		return nil, fmt.Errorf("load replay events: %w", err)
	}
	defer eventRows.Close()
	events := make([]domain.Event, 0, len(ids))
	for eventRows.Next() {
		event, err := scanEvent(eventRows)
		if err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	if err := eventRows.Err(); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit replay preparation: %w", err)
	}
	return events, nil
}
