package store

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Migration is one ordered, checksummed schema change.
type Migration struct {
	Version  int
	Name     string
	SQL      string
	DownSQL  string
	Checksum string
	HasDown  bool
}

// Migrate applies outstanding migrations and records their checksums. Applied
// migrations are immutable: changing an already applied file is an error rather
// than a silent divergence between environments.
func (s *Store) Migrate(ctx context.Context) (int, error) {
	migrations, err := loadMigrations()
	if err != nil {
		return 0, err
	}
	// Only one process may apply migrations at a time. The advisory lock lives on
	// a dedicated pooled connection and is released after the last migration.
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return 0, fmt.Errorf("acquire migration lock connection: %w", err)
	}
	defer conn.Release()
	const migrationLock int64 = 0x41544c41534d4947 // "ATLASMIG"
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrationLock); err != nil {
		return 0, fmt.Errorf("acquire migration lock: %w", err)
	}
	defer func() { _, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, migrationLock) }()

	if _, err := s.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
		    version    integer PRIMARY KEY,
		    name       text NOT NULL,
		    checksum   text NOT NULL,
		    applied_at timestamptz NOT NULL DEFAULT now()
		)`); err != nil {
		return 0, fmt.Errorf("create schema_migrations: %w", err)
	}

	applied := 0
	for _, m := range migrations {
		var existing string
		err := s.pool.QueryRow(ctx, `SELECT checksum FROM schema_migrations WHERE version = $1`, m.Version).Scan(&existing)
		switch {
		case err == nil:
			if existing != m.Checksum {
				return applied, fmt.Errorf("migration %04d_%s checksum changed after being applied", m.Version, m.Name)
			}
			continue
		case errors.Is(err, pgx.ErrNoRows):
		default:
			return applied, fmt.Errorf("read migration state: %w", err)
		}

		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return applied, fmt.Errorf("begin migration %d: %w", m.Version, err)
		}
		if _, err := tx.Exec(ctx, m.SQL); err != nil {
			_ = tx.Rollback(ctx)
			return applied, fmt.Errorf("apply migration %04d_%s: %w", m.Version, m.Name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version, name, checksum) VALUES ($1, $2, $3)`, m.Version, m.Name, m.Checksum); err != nil {
			_ = tx.Rollback(ctx)
			return applied, fmt.Errorf("record migration %d: %w", m.Version, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return applied, fmt.Errorf("commit migration %d: %w", m.Version, err)
		}
		applied++
		if s.log != nil {
			s.log.Info("schema migration applied", "version", m.Version, "name", m.Name)
		}
	}
	return applied, nil
}

func loadMigrations() ([]Migration, error) {
	entries, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		return nil, fmt.Errorf("read embedded migrations: %w", err)
	}
	out := make([]Migration, 0, len(entries))
	seen := map[int]bool{}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") || strings.HasSuffix(entry.Name(), ".down.sql") {
			continue
		}
		name := strings.TrimSuffix(entry.Name(), ".sql")
		versionPart, label, ok := strings.Cut(name, "_")
		if !ok {
			return nil, fmt.Errorf("migration %q must be named NNNN_description.sql", entry.Name())
		}
		version, err := strconv.Atoi(versionPart)
		if err != nil || version <= 0 {
			return nil, fmt.Errorf("migration %q has an invalid version", entry.Name())
		}
		if seen[version] {
			return nil, fmt.Errorf("duplicate migration version %d", version)
		}
		seen[version] = true
		content, err := migrationsFS.ReadFile(filepath.ToSlash(filepath.Join("migrations", entry.Name())))
		if err != nil {
			return nil, fmt.Errorf("read migration %q: %w", entry.Name(), err)
		}
		sum := sha256.Sum256(content)
		downName := strings.TrimSuffix(entry.Name(), ".sql") + ".down.sql"
		down, downErr := migrationsFS.ReadFile(filepath.ToSlash(filepath.Join("migrations", downName)))
		if downErr != nil && !errors.Is(downErr, fs.ErrNotExist) {
			return nil, fmt.Errorf("read down migration %q: %w", downName, downErr)
		}
		out = append(out, Migration{
			Version:  version,
			Name:     label,
			SQL:      string(content),
			DownSQL:  string(down),
			Checksum: hex.EncodeToString(sum[:]),
			HasDown:  downErr == nil,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Version < out[j].Version })
	return out, nil
}

// MigrateDown rolls back the most recently applied migrations. Every selected
// migration must have a down file; the check runs before anything is changed
// so a partial rollback cannot leave the schema between versions.
func (s *Store) MigrateDown(ctx context.Context, steps int) ([]int, error) {
	if steps < 1 {
		return nil, errors.New("migration steps must be at least 1")
	}
	migrations, err := loadMigrations()
	if err != nil {
		return nil, err
	}
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire migration lock connection: %w", err)
	}
	defer conn.Release()
	const migrationLock int64 = 0x41544c41534d4947
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrationLock); err != nil {
		return nil, fmt.Errorf("acquire migration lock: %w", err)
	}
	defer func() { _, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, migrationLock) }()
	if _, err := s.pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
		    version    integer PRIMARY KEY,
		    name       text NOT NULL,
		    checksum   text NOT NULL,
		    applied_at timestamptz NOT NULL DEFAULT now()
		)`); err != nil {
		return nil, fmt.Errorf("create schema_migrations: %w", err)
	}

	rows, err := s.pool.Query(ctx, `SELECT version FROM schema_migrations ORDER BY version DESC LIMIT $1`, steps)
	if err != nil {
		return nil, fmt.Errorf("list applied migrations: %w", err)
	}
	var versions []int
	for rows.Next() {
		var version int
		if err := rows.Scan(&version); err != nil {
			rows.Close()
			return nil, err
		}
		versions = append(versions, version)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(versions) == 0 {
		return nil, nil
	}
	byVersion := make(map[int]Migration, len(migrations))
	for _, m := range migrations {
		byVersion[m.Version] = m
	}
	for _, version := range versions {
		m, ok := byVersion[version]
		if !ok {
			return nil, fmt.Errorf("applied migration %d is not embedded in this binary", version)
		}
		if !m.HasDown {
			return nil, fmt.Errorf("migration %04d_%s has no down migration", m.Version, m.Name)
		}
	}

	rolledBack := make([]int, 0, len(versions))
	for _, version := range versions {
		m := byVersion[version]
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return rolledBack, fmt.Errorf("begin down migration %d: %w", version, err)
		}
		if _, err := tx.Exec(ctx, m.DownSQL); err != nil {
			_ = tx.Rollback(ctx)
			return rolledBack, fmt.Errorf("roll back migration %04d_%s: %w", m.Version, m.Name, err)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM schema_migrations WHERE version = $1`, version); err != nil {
			_ = tx.Rollback(ctx)
			return rolledBack, fmt.Errorf("record rollback %d: %w", version, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return rolledBack, fmt.Errorf("commit rollback %d: %w", version, err)
		}
		rolledBack = append(rolledBack, version)
		if s.log != nil {
			s.log.Info("schema migration rolled back", "version", version, "name", m.Name)
		}
	}
	return rolledBack, nil
}
