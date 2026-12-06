package store

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/config"
)

func TestIntegrationRetentionIsBoundedAndTerminalOnly(t *testing.T) {
	databaseURL := os.Getenv("ATLAS_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("ATLAS_TEST_DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	st, err := Open(ctx, config.Database{URL: databaseURL, MaxConns: 3, ConnectTimeout: 5 * time.Second}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	suffix := uuid.NewString()[:8]
	tenant := "ret-" + suffix
	if err := st.EnsureTenant(ctx, tenant, "Retention test "+suffix); err != nil {
		t.Fatal(err)
	}
	oldProcessed := uuid.New()
	oldAccepted := uuid.New()
	recentProcessed := uuid.New()
	now := time.Now().UTC()
	t.Cleanup(func() {
		cleanup, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, _ = st.Pool().Exec(cleanup, `DELETE FROM dead_letters WHERE tenant_id = $1`, tenant)
		_, _ = st.Pool().Exec(cleanup, `DELETE FROM events WHERE tenant_id = $1`, tenant)
		_, _ = st.Pool().Exec(cleanup, `DELETE FROM tenants WHERE id = $1`, tenant)
	})

	insert := func(id uuid.UUID, status string, received time.Time) {
		t.Helper()
		_, err := st.Pool().Exec(ctx, `
			INSERT INTO events (id, tenant_id, event_type, source, severity, description, geom, status, impact_radius_m, occurred_at, received_at)
			VALUES ($1, $2, 'road_closure', 'retention-itest', 3, 'retention fixture',
			        ST_SetSRID(ST_MakePoint(-122.33, 47.60), 4326), $3, 100, $4, $4)`,
			id, tenant, status, received)
		if err != nil {
			t.Fatal(err)
		}
	}
	insert(oldProcessed, "processed", now.Add(-72*time.Hour))
	insert(oldAccepted, "accepted", now.Add(-72*time.Hour))
	insert(recentProcessed, "processed", now.Add(-time.Hour))

	oldDead := uuid.New()
	recentDead := uuid.New()
	if _, err := st.Pool().Exec(ctx, `
		INSERT INTO dead_letters (tenant_id, event_id, subject, reason, attempts, payload, created_at)
		VALUES ($1, $2, 'events.itest', 'fixture', 5, '{}'::jsonb, $3),
		       ($1, $4, 'events.itest', 'fixture', 5, '{}'::jsonb, now())`,
		tenant, oldDead, now.Add(-96*time.Hour), recentDead); err != nil {
		t.Fatal(err)
	}

	result, err := st.ApplyRetention(ctx, now.Add(-24*time.Hour), now.Add(-48*time.Hour), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if result.Events < 1 || result.DeadLetters < 1 {
		t.Fatalf("retention result = %+v, want at least one event and one dead letter", result)
	}
	var acceptedCount, processedCount, oldProcessedCount int
	if err := st.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE id = $1`, oldAccepted).Scan(&acceptedCount); err != nil {
		t.Fatal(err)
	}
	if err := st.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE id = $1`, recentProcessed).Scan(&processedCount); err != nil {
		t.Fatal(err)
	}
	if err := st.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE id = $1`, oldProcessed).Scan(&oldProcessedCount); err != nil {
		t.Fatal(err)
	}
	if acceptedCount != 1 || processedCount != 1 || oldProcessedCount != 0 {
		t.Fatalf("retained accepted=%d recent=%d old=%d, want 1/1/0", acceptedCount, processedCount, oldProcessedCount)
	}
}
