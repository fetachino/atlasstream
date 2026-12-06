package store

import (
	"context"
	"fmt"
	"time"
)

// RetentionResult reports how many rows one bounded cleanup pass removed.
type RetentionResult struct {
	Events      int64
	DeadLetters int64
}

// ApplyRetention deletes at most batch terminal events and dead letters older
// than their cutoffs. Batching keeps table locks and WAL spikes bounded.
func (s *Store) ApplyRetention(ctx context.Context, eventCutoff, deadLetterCutoff time.Time, batch int) (RetentionResult, error) {
	if batch <= 0 {
		batch = 5000
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return RetentionResult{}, fmt.Errorf("begin retention: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	deadTag, err := tx.Exec(ctx, `
		WITH doomed AS (
		    SELECT id FROM dead_letters
		    WHERE created_at < $1
		    ORDER BY created_at
		    LIMIT $2
		)
		DELETE FROM dead_letters d USING doomed
		WHERE d.id = doomed.id`, deadLetterCutoff, batch)
	if err != nil {
		return RetentionResult{}, fmt.Errorf("delete old dead letters: %w", err)
	}
	eventTag, err := tx.Exec(ctx, `
		WITH doomed AS (
		    SELECT id FROM events
		    WHERE received_at < $1
		      AND status IN ('processed', 'failed', 'dead_lettered')
		    ORDER BY received_at
		    LIMIT $2
		)
		DELETE FROM events e USING doomed
		WHERE e.id = doomed.id`, eventCutoff, batch)
	if err != nil {
		return RetentionResult{}, fmt.Errorf("delete old events: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return RetentionResult{}, fmt.Errorf("commit retention: %w", err)
	}
	return RetentionResult{Events: eventTag.RowsAffected(), DeadLetters: deadTag.RowsAffected()}, nil
}
