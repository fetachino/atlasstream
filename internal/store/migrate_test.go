package store

import (
	"strings"
	"testing"
)

func TestEmbeddedMigrationsHaveDownFiles(t *testing.T) {
	migrations, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}
	if len(migrations) < 2 {
		t.Fatalf("migrations = %d, want at least 2", len(migrations))
	}
	for _, migration := range migrations {
		if migration.Version < 1 {
			t.Fatalf("migration %q has invalid version", migration.Name)
		}
		if !migration.HasDown || strings.TrimSpace(migration.DownSQL) == "" {
			t.Fatalf("migration %04d_%s is missing a down file", migration.Version, migration.Name)
		}
	}
}
