package store

import "context"

type tenantContextKey struct{}

// WithTenant scopes subsequent store calls to a tenant. API middleware sets
// this from the authenticated principal; background workers deliberately do not
// set it so they can process every tenant.
func WithTenant(ctx context.Context, tenant string) context.Context {
	if tenant == "" {
		tenant = "default"
	}
	return context.WithValue(ctx, tenantContextKey{}, tenant)
}

// TenantFromContext returns the current tenant, defaulting to the system tenant.
func TenantFromContext(ctx context.Context) string {
	if tenant, ok := ctx.Value(tenantContextKey{}).(string); ok && tenant != "" {
		return tenant
	}
	return "default"
}
