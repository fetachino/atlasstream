package store

import (
	"context"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/fetachino/atlasstream/internal/observability"
)

// errNoRows is an internal alias so the rest of the package can test for a
// missing row without importing pgx everywhere.
var errNoRows = pgx.ErrNoRows

type queryStartKey struct{}

// queryTracer records latency and failure counts for every SQL statement the
// pool executes. Label values are the leading SQL verb, keeping cardinality
// bounded regardless of how many distinct statements exist.
type queryTracer struct {
	metrics *observability.Metrics
}

func (t *queryTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return context.WithValue(ctx, queryStartKey{}, time.Now())
}

func (t *queryTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	start, ok := ctx.Value(queryStartKey{}).(time.Time)
	if !ok {
		return
	}
	op := classifySQL(data.CommandTag.String())
	t.metrics.DBDuration.WithLabelValues(op).Observe(time.Since(start).Seconds())
	if data.Err != nil {
		t.metrics.DBErrors.WithLabelValues(op).Inc()
	}
}

func classifySQL(tag string) string {
	fields := strings.Fields(strings.ToUpper(tag))
	if len(fields) == 0 {
		return "other"
	}
	switch fields[0] {
	case "SELECT", "INSERT", "UPDATE", "DELETE":
		return strings.ToLower(fields[0])
	case "BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE":
		return "transaction"
	case "CREATE", "ALTER", "DROP":
		return "schema"
	default:
		return "other"
	}
}

