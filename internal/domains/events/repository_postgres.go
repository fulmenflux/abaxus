package events

import (
	"context"
	"errors"
	"github.com/jackc/pgx/v5"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/queue"
	"github.com/jackc/pgx/v5/pgxpool"
)

// eventRepository is the generic EventRepository implementation.
// It delegates high-volume event storage to an EventStore (Postgres,
// TimescaleDB, ClickHouse, …) and event transport to a Queue — both pluggable
// backends injected at construction time. metrics/quarantined_events are
// administrative Postgres tables, not part of the pluggable storage concern
// (mirrors how the usage domain queries `metrics` directly), so db is used
// directly for those two methods only.
type eventRepository struct {
	store eventstore.EventStore
	queue queue.Queue
	db    *pgxpool.Pool
}

// NewRepository returns an EventRepository backed by the given EventStore,
// Queue, and database pool. Use this everywhere a repository is constructed;
// the concrete store backend is chosen at startup and carried in container.App.
func NewRepository(store eventstore.EventStore, q queue.Queue, db *pgxpool.Pool) EventRepository {
	return &eventRepository{store: store, queue: q, db: db}
}

func (r *eventRepository) LookupKeys(ctx context.Context, refs []eventstore.KeyRef) (map[eventstore.KeyRef]eventstore.KeyInfo, error) {
	if kl, ok := r.store.(eventstore.KeyLookup); ok {
		return kl.LookupKeys(ctx, refs)
	}
	// Stores without a set-based lookup (ClickHouse) answer per event.
	out := make(map[eventstore.KeyRef]eventstore.KeyInfo, len(refs))
	for _, ref := range refs {
		found, id, err := r.store.CheckIdempotency(ctx, ref.ProjectID, eventstore.KeyHash(ref.Source, ref.ID))
		if err != nil {
			return nil, err
		}
		if found {
			out[ref] = eventstore.KeyInfo{EventID: id}
		}
	}
	return out, nil
}

func (r *eventRepository) Enqueue(ctx context.Context, items []queue.Item) error {
	return r.queue.PublishBatch(ctx, items)
}

func (r *eventRepository) WriteDirect(ctx context.Context, evts []domain.Event, mode eventstore.WriteMode) (eventstore.WriteResult, error) {
	bw, ok := r.store.(eventstore.BatchWriter)
	if !ok {
		return r.writeDirectLegacy(ctx, evts, mode)
	}
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return eventstore.WriteResult{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	res, err := bw.WriteBatch(ctx, tx, evts, mode)
	if err != nil {
		return res, err
	}
	if err := tx.Commit(ctx); err != nil {
		return res, err
	}
	return res, nil
}

// writeDirectLegacy serves stores that cannot join a Postgres transaction. It
// keeps the older check-then-write behaviour, so it does NOT give the
// concurrent-duplicate guarantee of WriteBatch; documented for those backends.
func (r *eventRepository) writeDirectLegacy(ctx context.Context, evts []domain.Event, mode eventstore.WriteMode) (eventstore.WriteResult, error) {
	res := eventstore.WriteResult{Outcomes: make([]eventstore.Outcome, len(evts))}
	for i, e := range evts {
		hash := eventstore.KeyHash(e.Source, e.ID)
		found, _, err := r.store.CheckIdempotency(ctx, e.ProjectID, hash)
		if err != nil {
			return res, err
		}
		if found {
			res.Outcomes[i] = eventstore.OutcomeDuplicate
			res.Duplicates++
			continue
		}
		if _, err := r.store.Ingest(ctx, e); err != nil {
			return res, err
		}
		if err := r.store.StoreIdempotencyKey(ctx, e.ProjectID, hash, e.ID); err != nil {
			return res, err
		}
		res.Inserted++
		if mode == eventstore.WriteBackfill {
			if err := r.store.InvalidateAggregates(ctx, e.ProjectID, e.Subject, e.Type, eventstore.PeriodStart(e)); err != nil {
				return res, err
			}
		}
	}
	return res, nil
}

func (r *eventRepository) List(ctx context.Context, f ListFilter) ([]domain.Event, error) {
	return r.store.ListEvents(ctx, f)
}

func (r *eventRepository) Histogram(ctx context.Context, f HistogramFilter) ([]domain.HistogramBucket, error) {
	return r.store.Histogram(ctx, f)
}

func (r *eventRepository) GetMetricPolicy(ctx context.Context, projectID, metricKey string) (int, string, string, error) {
	q := `SELECT clock_skew_tolerance_seconds, late_event_policy, kind FROM metrics WHERE key = $1`
	args := []any{metricKey}
	if projectID != "" {
		q += ` AND project_id = $2`
		args = append(args, projectID)
	}
	var clockSkewSeconds int
	var lateEventPolicy, kind string
	err := r.db.QueryRow(ctx, q, args...).Scan(&clockSkewSeconds, &lateEventPolicy, &kind)
	return clockSkewSeconds, lateEventPolicy, kind, err
}

func (r *eventRepository) QuarantineEvent(ctx context.Context, evt domain.Event, reason string) error {
	_, err := r.db.Exec(ctx,
		`INSERT INTO quarantined_events
		 (seq, id, source, specversion, type, subject, subscription_id, value, event_time, received_at, properties, project_id, reason)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
		evt.Seq, evt.ID, evt.Source, evt.SpecVersion, evt.Type, evt.Subject,
		evt.Data.SubscriptionID, evt.Data.Value, evt.Time, evt.ReceivedAt, evt.Data.Properties, evt.ProjectID, reason,
	)
	return err
}

func (r *eventRepository) HardCap(ctx context.Context, projectID, customerID, metricKey string, periodStart time.Time) (CapState, bool, error) {
	var st CapState
	err := r.db.QueryRow(ctx, `
		SELECT b.limit_value, COALESCE(ua.agg_value, 0), m.aggregation_type
		  FROM budgets b
		  JOIN metrics m ON m.key = b.metric_key AND m.project_id = b.project_id
		  LEFT JOIN usage_aggregates ua
		    ON ua.project_id = b.project_id AND ua.customer_id = b.customer_id
		   AND ua.metric_key = b.metric_key AND ua.period_start = $4
		 WHERE b.project_id = $1 AND b.customer_id = $2 AND b.metric_key = $3 AND b.hard_cap`,
		projectID, customerID, metricKey, periodStart).Scan(&st.Limit, &st.Usage, &st.Aggregation)
	if errors.Is(err, pgx.ErrNoRows) {
		return st, false, nil
	}
	return st, err == nil, err
}
