package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/connectors"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/events"
	"github.com/abaxus/abaxus-api/internal/encryption"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// identifier is what a cursor column name may look like. It is quoted into
// the query, so nothing else is allowed.
var identifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// SQLSource is a saved query polled on an interval. The connection string is
// never returned.
type SQLSource struct {
	ID              string             `json:"id"`
	Name            string             `json:"name"`
	Query           string             `json:"query"`
	CursorColumn    string             `json:"cursor_column"`
	Mapping         connectors.Mapping `json:"mapping"`
	IntervalSeconds int                `json:"interval_seconds"`
	BatchSize       int                `json:"batch_size"`
	Cursor          *string            `json:"cursor,omitempty"`
	Active          bool               `json:"active"`
	LastRunAt       *time.Time         `json:"last_run_at,omitempty"`
	LastError       string             `json:"last_error,omitempty"`
	LastRows        int64              `json:"last_rows"`
}

// SQLSourceInput creates a source.
type SQLSourceInput struct {
	Name            string             `json:"name"`
	DSN             string             `json:"dsn"`
	Query           string             `json:"query"`
	CursorColumn    string             `json:"cursor_column"`
	Mapping         connectors.Mapping `json:"mapping"`
	IntervalSeconds int                `json:"interval_seconds"`
	BatchSize       int                `json:"batch_size"`
}

// Validate checks the input without touching any database.
func (in *SQLSourceInput) Validate() error {
	switch {
	case strings.TrimSpace(in.Name) == "":
		return errors.New("name is required")
	case engineOf(in.DSN) == "":
		return errors.New("dsn must be a postgres:// or mysql:// connection string")
	case strings.TrimSpace(in.Query) == "":
		return errors.New("query is required")
	case strings.Contains(in.Query, ";"):
		return errors.New("query must be a single SELECT without ';'")
	case !identifier.MatchString(in.CursorColumn):
		return errors.New("cursor_column must be a plain column name returned by the query")
	}
	if in.IntervalSeconds == 0 {
		in.IntervalSeconds = 60
	}
	if in.IntervalSeconds < 5 {
		return errors.New("interval_seconds must be at least 5")
	}
	if in.BatchSize == 0 {
		in.BatchSize = 1000
	}
	if in.BatchSize < 1 || in.BatchSize > 10000 {
		return errors.New("batch_size must be between 1 and 10000")
	}
	return in.Mapping.Validate()
}

// SQLService stores and runs SQL sources.
type SQLService struct {
	db     *pgxpool.Pool
	svc    events.EventService
	encKey string
	log    zerolog.Logger
}

// NewSQLService creates a SQLService.
func NewSQLService(db *pgxpool.Pool, svc events.EventService, encKey string, log zerolog.Logger) *SQLService {
	return &SQLService{db: db, svc: svc, encKey: encKey, log: log}
}

func project(ctx context.Context) string {
	if p := middleware.ProjectIDFromContext(ctx); p != "" {
		return p
	}
	return "proj_default"
}

// buildQuery wraps the user's query. Rows at the cursor are read again (>=)
// because a batch can end in the middle of rows that share one cursor value;
// their event ids are the same, so reading them again counts nothing twice.
func buildQuery(userQuery, cursorColumn string, hasCursor bool) string {
	q := `SELECT to_jsonb(q) AS rec, q."` + cursorColumn + `"::text AS cur FROM (` + userQuery + `) AS q`
	if hasCursor {
		q += ` WHERE q."` + cursorColumn + `" >= $1`
	}
	q += ` ORDER BY q."` + cursorColumn + `" LIMIT ` // limit appended by caller
	return q
}

// row is one result row: the record and its cursor value.
type row struct {
	rec map[string]any
	cur string
}

// engineOf names the database a connection string is for: "postgres", "mysql", or "".
func engineOf(dsn string) string {
	switch {
	case strings.HasPrefix(dsn, "postgres://"), strings.HasPrefix(dsn, "postgresql://"):
		return "postgres"
	case strings.HasPrefix(dsn, "mysql://"):
		return "mysql"
	}
	return ""
}

// fetch reads up to limit rows after cursor from the source database, in a
// read-only transaction with a timeout.
func fetch(ctx context.Context, dsn, userQuery, cursorColumn string, cursor *string, limit int) ([]row, error) {
	if engineOf(dsn) == "mysql" {
		return fetchMySQL(ctx, dsn, userQuery, cursorColumn, cursor, limit)
	}
	return fetchPostgres(ctx, dsn, userQuery, cursorColumn, cursor, limit)
}

func fetchPostgres(ctx context.Context, dsn, userQuery, cursorColumn string, cursor *string, limit int) ([]row, error) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `SET LOCAL statement_timeout = '30s'`); err != nil {
		return nil, err
	}

	q := buildQuery(userQuery, cursorColumn, cursor != nil) + fmt.Sprint(limit)
	var args []any
	if cursor != nil {
		args = append(args, *cursor)
	}
	rs, err := tx.Query(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}
	defer rs.Close()
	var out []row
	for rs.Next() {
		var raw []byte
		var cur *string
		if err := rs.Scan(&raw, &cur); err != nil {
			return nil, err
		}
		var rec map[string]any
		dec := json.NewDecoder(strings.NewReader(string(raw)))
		dec.UseNumber()
		if err := dec.Decode(&rec); err != nil {
			return nil, err
		}
		if cur == nil {
			return nil, fmt.Errorf("cursor column %q is NULL in a row; it must never be NULL", cursorColumn)
		}
		out = append(out, row{rec: rec, cur: *cur})
	}
	return out, rs.Err()
}

// Create validates the input, proves the query runs, and saves the source.
func (s *SQLService) Create(ctx context.Context, in SQLSourceInput) (SQLSource, error) {
	var src SQLSource
	if err := in.Validate(); err != nil {
		return src, &InputError{err}
	}
	if _, err := fetch(ctx, in.DSN, in.Query, in.CursorColumn, nil, 1); err != nil {
		return src, &InputError{fmt.Errorf("test run failed: %w", err)}
	}
	enc, err := encryption.Encrypt(s.encKey, []byte(in.DSN))
	if err != nil {
		return src, err
	}
	mapping, _ := json.Marshal(in.Mapping)
	id := "sql_" + idgen.NewULID()
	err = s.db.QueryRow(ctx, `
		INSERT INTO sql_sources (id, project_id, name, dsn_enc, query, cursor_column, mapping, interval_seconds, batch_size)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		RETURNING id`, id, project(ctx), in.Name, enc, in.Query, in.CursorColumn, mapping, in.IntervalSeconds, in.BatchSize).Scan(&src.ID)
	if err != nil {
		if strings.Contains(err.Error(), "sql_sources_project_id_name_key") {
			return src, &InputError{fmt.Errorf("a source named %q already exists", in.Name)}
		}
		return src, err
	}
	return s.Get(ctx, id)
}

// InputError marks a problem the caller can fix.
type InputError struct{ Err error }

func (e *InputError) Error() string { return e.Err.Error() }
func (e *InputError) Unwrap() error { return e.Err }

// ErrNotFound means no such source.
var ErrNotFound = errors.New("source not found")

const selectSource = `SELECT id, name, query, cursor_column, mapping, interval_seconds, batch_size, cursor_value,
	active, last_run_at, COALESCE(last_error,''), last_rows FROM sql_sources`

func scanSource(r pgx.Row) (SQLSource, error) {
	var src SQLSource
	var mapping []byte
	if err := r.Scan(&src.ID, &src.Name, &src.Query, &src.CursorColumn, &mapping, &src.IntervalSeconds, &src.BatchSize,
		&src.Cursor, &src.Active, &src.LastRunAt, &src.LastError, &src.LastRows); err != nil {
		return src, err
	}
	return src, json.Unmarshal(mapping, &src.Mapping)
}

// Get returns one source of the project.
func (s *SQLService) Get(ctx context.Context, id string) (SQLSource, error) {
	src, err := scanSource(s.db.QueryRow(ctx, selectSource+` WHERE id=$1 AND project_id=$2`, id, project(ctx)))
	if errors.Is(err, pgx.ErrNoRows) {
		return src, ErrNotFound
	}
	return src, err
}

// List returns the project's sources.
func (s *SQLService) List(ctx context.Context) ([]SQLSource, error) {
	rows, err := s.db.Query(ctx, selectSource+` WHERE project_id=$1 ORDER BY name`, project(ctx))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []SQLSource{}
	for rows.Next() {
		src, err := scanSource(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, src)
	}
	return out, rows.Err()
}

// Delete removes a source.
func (s *SQLService) Delete(ctx context.Context, id string) error {
	tag, err := s.db.Exec(ctx, `DELETE FROM sql_sources WHERE id=$1 AND project_id=$2`, id, project(ctx))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// RunNow polls one source once and returns what happened.
func (s *SQLService) RunNow(ctx context.Context, id string) (Summary, error) {
	var sum Summary
	var projectID, enc string
	if err := s.db.QueryRow(ctx, `SELECT project_id, dsn_enc FROM sql_sources WHERE id=$1 AND project_id=$2`, id, project(ctx)).
		Scan(&projectID, &enc); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return sum, ErrNotFound
		}
		return sum, err
	}
	return s.poll(ctx, id, projectID, enc)
}

// poll reads one batch, ingests it and moves the cursor.
//
// The cursor only moves after the batch went through the ingest service, so a
// failure re-reads the same rows next time, and the event ids (source, row id)
// keep that from counting anything twice. Rows that cannot be mapped are
// reported in last_error and skipped: one bad row must not stop the source.
func (s *SQLService) poll(ctx context.Context, id, projectID, enc string) (sum Summary, err error) {
	defer func() {
		msg := ""
		switch {
		case err != nil:
			msg = err.Error()
		case len(sum.Errors) > 0:
			msg = fmt.Sprintf("%d rows skipped: %s", sum.Rejected, sum.Errors[0])
		}
		_, _ = s.db.Exec(context.Background(), `
			UPDATE sql_sources SET last_run_at = now(),
			  last_error = CASE WHEN $3 = 0 AND $2 = '' THEN
			                 CASE WHEN last_error LIKE '% skipped:%' THEN last_error ELSE NULL END
			               ELSE NULLIF($2,'') END,
			  last_rows = CASE WHEN $3 = 0 AND $2 = '' THEN last_rows ELSE $3 END
			WHERE id = $1`, id, msg, sum.Received)
	}()

	src, err := scanSource(s.db.QueryRow(ctx, selectSource+` WHERE id=$1`, id))
	if err != nil {
		return sum, err
	}
	dsnBytes, err := encryption.Decrypt(s.encKey, enc)
	if err != nil {
		return sum, fmt.Errorf("decrypt connection string: %w", err)
	}
	rows, err := fetch(ctx, string(dsnBytes), src.Query, src.CursorColumn, src.Cursor, src.BatchSize)
	if err != nil {
		return sum, err
	}
	sum.Received = len(rows)
	if len(rows) == 0 {
		return sum, nil
	}
	if len(rows) == src.BatchSize && src.Cursor != nil && rows[0].cur == *src.Cursor && rows[len(rows)-1].cur == *src.Cursor {
		return sum, fmt.Errorf("more than batch_size (%d) rows share the cursor value %q; use a column that increases, or raise batch_size", src.BatchSize, *src.Cursor)
	}

	source := src.Mapping.Source
	evs := make([]domain.EventInput, 0, len(rows))
	labels := make([]string, 0, len(rows))
	for i, r := range rows {
		ev, mapErr := src.Mapping.ToEvent(r.rec)
		if mapErr != nil {
			sum.addError(fmt.Sprintf("row %d: %v", i+1, mapErr))
			continue
		}
		if source == "" {
			ev.Source = "sql:" + src.Name
		}
		evs = append(evs, ev)
		labels = append(labels, fmt.Sprintf("row %d", i+1))
	}
	ingestCtx := middleware.WithProjectID(ctx, projectID)
	if infra := IngestEvents(ingestCtx, s.svc, evs, labels, &sum); infra != nil {
		return sum, infra
	}
	_, err = s.db.Exec(ctx, `UPDATE sql_sources SET cursor_value=$2 WHERE id=$1`, id, rows[len(rows)-1].cur)
	return sum, err
}

// Run polls every due source until ctx ends.
func (s *SQLService) Run(ctx context.Context) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.runDue(ctx)
		}
	}
}

// runDue claims each due source (so replicas do not poll the same one at the
// same moment) and polls it.
func (s *SQLService) runDue(ctx context.Context) {
	rows, err := s.db.Query(ctx, `
		UPDATE sql_sources SET last_run_at = now()
		 WHERE active AND (last_run_at IS NULL OR last_run_at + make_interval(secs => interval_seconds) <= now())
		RETURNING id, project_id, dsn_enc`)
	if err != nil {
		s.log.Error().Err(err).Msg("claim sql sources")
		return
	}
	type due struct{ id, project, enc string }
	var list []due
	for rows.Next() {
		var d due
		if err := rows.Scan(&d.id, &d.project, &d.enc); err == nil {
			list = append(list, d)
		}
	}
	rows.Close()
	for _, d := range list {
		if _, err := s.poll(ctx, d.id, d.project, d.enc); err != nil {
			s.log.Warn().Err(err).Str("source", d.id).Msg("sql source poll failed")
		}
	}
}
