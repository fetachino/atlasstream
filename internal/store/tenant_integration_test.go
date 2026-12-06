package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fetachino/atlasstream/internal/domain"
)

func TestIntegrationTenantIsolation(t *testing.T) {
	st := integrationStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	suffix := uuid.NewString()[:8]
	tenantA := "itest_a_" + suffix
	tenantB := "itest_b_" + suffix
	for _, tenant := range []string{tenantA, tenantB} {
		if _, err := st.Pool().Exec(ctx, `INSERT INTO tenants (id, name) VALUES ($1, $1)`, tenant); err != nil {
			t.Fatalf("insert tenant %s: %v", tenant, err)
		}
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = st.Pool().Exec(cleanupCtx, `DELETE FROM dead_letters WHERE tenant_id = ANY($1)`, []string{tenantA, tenantB})
		_, _ = st.Pool().Exec(cleanupCtx, `DELETE FROM events WHERE tenant_id = ANY($1)`, []string{tenantA, tenantB})
		_, _ = st.Pool().Exec(cleanupCtx, `DELETE FROM tenants WHERE id = ANY($1)`, []string{tenantA, tenantB})
	})

	event := integrationEvent("tenant_isolation_"+suffix, time.Now().UTC())
	ctxA := WithTenant(ctx, tenantA)
	ctxB := WithTenant(ctx, tenantB)
	created, err := st.CreateEvent(ctxA, event)
	if err != nil || !created {
		t.Fatalf("CreateEvent A = %v, %v", created, err)
	}

	got, err := st.GetEvent(ctxA, event.ID)
	if err != nil {
		t.Fatalf("GetEvent A: %v", err)
	}
	if got.TenantID != tenantA {
		t.Fatalf("tenant = %q, want %q", got.TenantID, tenantA)
	}
	if _, err := st.GetEvent(ctxB, event.ID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("GetEvent B error = %v, want not found", err)
	}

	events, _, err := st.ListEvents(ctxB, EventFilter{Limit: 10})
	if err != nil {
		t.Fatalf("ListEvents B: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("tenant B saw %d events from tenant A", len(events))
	}
	counts, err := st.StatusCounts(ctxB)
	if err != nil {
		t.Fatalf("StatusCounts B: %v", err)
	}
	if counts[domain.StatusAccepted] != 0 {
		t.Fatalf("tenant B status counts = %+v", counts)
	}
	summary, err := st.MetricsSummary(ctxB, time.Hour)
	if err != nil {
		t.Fatalf("MetricsSummary B: %v", err)
	}
	if summary.TotalEvents != 0 {
		t.Fatalf("tenant B total events = %d, want 0", summary.TotalEvents)
	}
}
