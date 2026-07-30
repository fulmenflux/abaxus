package pgq

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// partitionNamePrefix matches the naming scheme the migrations package uses
// for events' monthly RANGE partitions (ADR-008): events_YYYY_MM.
const partitionNamePrefix = "events_"

// ensureFuturePartitions creates monthly events_YYYY_MM partitions covering
// [current month, current month + monthsAhead], so ingest never blocks
// waiting on a partition that doesn't exist yet. The one-time migration
// (internal/migrations) only creates partitions up to the cutover moment —
// this periodic call is what keeps coverage rolling forward as time passes.
// A no-op (CREATE TABLE IF NOT EXISTS) when the partition already exists.
func ensureFuturePartitions(ctx context.Context, db *pgxpool.Pool, monthsAhead int) error {
	now := time.Now().UTC()
	monthStart := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i <= monthsAhead; i++ {
		start := monthStart.AddDate(0, i, 0)
		end := start.AddDate(0, 1, 0)
		name := partitionName(start)
		// Partition bounds can't be bind parameters — PostgreSQL's DDL
		// grammar requires literal constants in FOR VALUES FROM/TO (the
		// migration's own PL/pgSQL block hits the same constraint and uses
		// format(...%L...) for the same reason). name and the timestamps
		// are fully derived from computed values, never external input, so
		// direct interpolation is safe here.
		query := fmt.Sprintf(
			`CREATE TABLE IF NOT EXISTS %s PARTITION OF events FOR VALUES FROM ('%s') TO ('%s')`,
			name, start.Format(time.RFC3339), end.Format(time.RFC3339))
		if _, err := db.Exec(ctx, query); err != nil {
			return fmt.Errorf("ensure partition %s: %w", name, err)
		}
	}
	return nil
}

// dropExpiredPartitions drops whole monthly partitions entirely older than
// retentionMonths (a DROP TABLE, not a row-by-row DELETE — the cheap,
// metadata-only operation partitioning exists to enable). retentionMonths
// <= 0 means retain forever; the "events_default" catch-all partition is
// never dropped. Returns the names of partitions that were dropped.
func dropExpiredPartitions(ctx context.Context, db *pgxpool.Pool, retentionMonths int) ([]string, error) {
	if retentionMonths <= 0 {
		return nil, nil
	}
	cutoff := time.Now().UTC().AddDate(0, -retentionMonths, 0)
	cutoffMonth := time.Date(cutoff.Year(), cutoff.Month(), 1, 0, 0, 0, 0, time.UTC)

	rows, err := db.Query(ctx, `
		SELECT c.relname
		FROM pg_inherits i
		JOIN pg_class c ON c.oid = i.inhrelid
		JOIN pg_class p ON p.oid = i.inhparent
		WHERE p.relname = 'events'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var candidates []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			continue
		}
		candidates = append(candidates, name)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	var dropped []string
	for _, name := range candidates {
		month, ok := parsePartitionMonth(name)
		if !ok {
			continue // "events_default" or anything not matching the naming scheme
		}
		if month.Before(cutoffMonth) {
			if _, err := db.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS %s`, name)); err != nil {
				return dropped, fmt.Errorf("drop partition %s: %w", name, err)
			}
			dropped = append(dropped, name)
		}
	}
	return dropped, nil
}

func partitionName(monthStart time.Time) string {
	return fmt.Sprintf("%s%04d_%02d", partitionNamePrefix, monthStart.Year(), int(monthStart.Month()))
}

// parsePartitionMonth extracts the month a dated partition covers from its
// name (events_YYYY_MM). Returns ok=false for names that don't match,
// notably the "events_default" catch-all.
func parsePartitionMonth(name string) (time.Time, bool) {
	suffix, found := strings.CutPrefix(name, partitionNamePrefix)
	if !found {
		return time.Time{}, false
	}
	t, err := time.Parse("2006_01", suffix)
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}
