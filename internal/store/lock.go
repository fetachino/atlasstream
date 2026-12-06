package store

import (
	"context"
	"fmt"
	"time"
)

// Advisory lock namespaces used for cross-replica background work.
const (
	ReconcilerLockKey int64 = 0x41535245434f4e43 // "ASRECONC"
	RetentionLockKey  int64 = 0x4153524554454e54 // "ASRETENT"
)

// TryAdvisoryLock attempts to become the single owner of a background job.
// It uses a dedicated pool connection because PostgreSQL advisory locks are
// session-scoped. The returned release function is safe to call once.
func (s *Store) TryAdvisoryLock(ctx context.Context, key int64) (func(), bool, error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("acquire advisory lock connection: %w", err)
	}
	var acquired bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, key).Scan(&acquired); err != nil {
		conn.Release()
		return nil, false, fmt.Errorf("try advisory lock: %w", err)
	}
	if !acquired {
		conn.Release()
		return func() {}, false, nil
	}
	release := func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = conn.Exec(releaseCtx, `SELECT pg_advisory_unlock($1)`, key)
		conn.Release()
	}
	return release, true, nil
}
