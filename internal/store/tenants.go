package store

import (
	"context"
	"fmt"
	"regexp"
)

var tenantIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{1,63}$`)

// EnsureTenant creates a tenant record if it does not exist. It is used by
// connectors configured with a tenant that has no API key yet and by API
// startup for every tenant referenced by a configured key. Creating a tenant
// row does not grant access; authentication still requires a valid key.
func (s *Store) EnsureTenant(ctx context.Context, id, name string) error {
	if !tenantIDPattern.MatchString(id) {
		return fmt.Errorf("invalid tenant %q", id)
	}
	if name == "" {
		name = id
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO tenants (id, name) VALUES ($1, $2)
		ON CONFLICT (id) DO NOTHING`, id, name)
	if err != nil {
		return fmt.Errorf("ensure tenant: %w", err)
	}
	return nil
}
