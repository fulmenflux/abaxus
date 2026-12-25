package eventstore

import (
	"context"
	"fmt"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TimescaleStore is the EventStore for a TimescaleDB server.
//
// It uses the same schema as PostgresStore: events is a natively partitioned
// table (one partition per month), not a hypertable, and there is no
// compression and no continuous aggregate; usage_aggregates is maintained the
// same way on both. The only difference is Histogram, which buckets with
// time_bucket() instead of date_trunc(). Everything else is PostgresStore's,
// embedded, so a fix to one store is a fix to both.
//
// Converting events to a hypertable (for compression) would mean rebuilding
// the partitioned table and is not done by the migrations.
type TimescaleStore struct {
	*PostgresStore
}

// NewTimescale returns a TimescaleStore backed by the given connection pool.
// time_bucket() needs the timescaledb extension in the database.
func NewTimescale(db *pgxpool.Pool) *TimescaleStore {
	return &TimescaleStore{PostgresStore: NewPostgres(db)}
}

// Histogram buckets with time_bucket(). Granularity is validated by the
// service layer before it reaches the store.
func (s *TimescaleStore) Histogram(ctx context.Context, f HistogramFilter) ([]domain.HistogramBucket, error) {
	return histogram(ctx, s.db, fmt.Sprintf(`time_bucket('%s', event_time)`, timescaleBucket(f.Granularity)), f)
}

// timescaleBucket maps the API granularity string to a time_bucket interval literal.
func timescaleBucket(granularity string) string {
	switch granularity {
	case "week":
		return "7 days"
	case "month":
		return "1 month"
	default: // "day"
		return "1 day"
	}
}

// The worker's single-transaction path and the batched key lookup find these
// by type assertion, so the promoted methods must keep satisfying them.
var (
	_ EventStore  = (*TimescaleStore)(nil)
	_ BatchWriter = (*TimescaleStore)(nil)
	_ KeyLookup   = (*TimescaleStore)(nil)
	_ BatchWriter = (*PostgresStore)(nil)
	_ KeyLookup   = (*PostgresStore)(nil)
)
