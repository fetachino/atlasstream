package store

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/fetachino/atlasstream/internal/config"
)

func TestIntegrationMigrationForwardAndRollback(t *testing.T) {
	databaseURL := os.Getenv("ATLAS_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("ATLAS_TEST_DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	adminURL := databaseURLWithName(t, databaseURL, "postgres")
	admin, err := pgxpool.New(ctx, adminURL)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	name := "atlasstream_migrate_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
	identifier := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+identifier); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cleanupCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanupCancel()
		_, _ = admin.Exec(cleanup, "DROP DATABASE IF EXISTS "+identifier+" WITH (FORCE)")
	})

	testURL := databaseURLWithName(t, databaseURL, name)
	st, err := Open(ctx, config.Database{URL: testURL, MaxConns: 2, ConnectTimeout: 5 * time.Second}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	applied, err := st.Migrate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if applied != 3 {
		t.Fatalf("applied = %d, want 3", applied)
	}
	var hasKeyColumn bool
	if err := st.Pool().QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'events' AND column_name = 'api_key_name')`).Scan(&hasKeyColumn); err != nil {
		t.Fatal(err)
	}
	if !hasKeyColumn {
		t.Fatal("api_key_name column was not created")
	}

	rolled, err := st.MigrateDown(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(rolled) != "[3]" {
		t.Fatalf("one-step rollback = %v, want [3]", rolled)
	}
	if err := st.Pool().QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'events' AND column_name = 'api_key_name')`).Scan(&hasKeyColumn); err != nil {
		t.Fatal(err)
	}
	if hasKeyColumn {
		t.Fatal("api_key_name column still exists after rollback")
	}

	rolled, err = st.MigrateDown(ctx, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(rolled) != "[2 1]" {
		t.Fatalf("remaining rollback = %v, want [2 1]", rolled)
	}
	var eventsTable *string
	if err := st.Pool().QueryRow(ctx, `SELECT to_regclass(current_schema() || '.events')::text`).Scan(&eventsTable); err != nil {
		t.Fatal(err)
	}
	if eventsTable != nil {
		t.Fatalf("events table still exists after rollback: %v", *eventsTable)
	}
}

func databaseURLWithName(t *testing.T, raw, name string) string {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse database URL: %v", err)
	}
	u.Path = "/" + name
	return u.String()
}
