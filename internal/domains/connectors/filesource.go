package connectors

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/connectors"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/events"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// folderName is what a source's folder may look like: one plain name.
var folderName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

const (
	maxFileBytes = 64 << 20
	settleTime   = 2 * time.Second // a file changed more recently may still be written
)

// FileSource is a watched folder.
type FileSource struct {
	ID              string             `json:"id"`
	Name            string             `json:"name"`
	Folder          string             `json:"folder"`
	Mapping         connectors.Mapping `json:"mapping"`
	IntervalSeconds int                `json:"interval_seconds"`
	Active          bool               `json:"active"`
	LastRunAt       *time.Time         `json:"last_run_at,omitempty"`
	LastError       string             `json:"last_error,omitempty"`
	LastFiles       int                `json:"last_files"`
}

// FileSourceInput creates a source.
type FileSourceInput struct {
	Name            string             `json:"name"`
	Folder          string             `json:"folder"`
	Mapping         connectors.Mapping `json:"mapping"`
	IntervalSeconds int                `json:"interval_seconds"`
}

// Validate checks the input.
func (in *FileSourceInput) Validate() error {
	switch {
	case strings.TrimSpace(in.Name) == "":
		return errors.New("name is required")
	case !folderName.MatchString(in.Folder):
		return errors.New("folder must be one plain name (letters, digits, - and _), not a path")
	}
	if in.IntervalSeconds == 0 {
		in.IntervalSeconds = 10
	}
	if in.IntervalSeconds < 2 {
		return errors.New("interval_seconds must be at least 2")
	}
	return in.Mapping.Validate()
}

// FileService stores and polls file sources.
type FileService struct {
	db   *pgxpool.Pool
	svc  events.EventService
	root string
	log  zerolog.Logger
}

// NewFileService creates a FileService. root is events.file_drop_root; empty turns it off.
func NewFileService(db *pgxpool.Pool, svc events.EventService, root string, log zerolog.Logger) *FileService {
	return &FileService{db: db, svc: svc, root: root, log: log}
}

// Enabled reports whether file drop is configured.
func (s *FileService) Enabled() bool { return s.root != "" }

// ErrFileDropOff means events.file_drop_root is not set.
var ErrFileDropOff = errors.New("file drop is off: set events.file_drop_root (FILE_DROP_ROOT) on the server")

// Create saves the source and creates its folders.
func (s *FileService) Create(ctx context.Context, in FileSourceInput) (FileSource, error) {
	var src FileSource
	if !s.Enabled() {
		return src, &InputError{ErrFileDropOff}
	}
	if err := in.Validate(); err != nil {
		return src, &InputError{err}
	}
	for _, d := range []string{"", "processed", "failed"} {
		if err := os.MkdirAll(filepath.Join(s.root, in.Folder, d), 0o750); err != nil {
			return src, fmt.Errorf("create folder: %w", err)
		}
	}
	mapping, _ := json.Marshal(in.Mapping)
	id := "file_" + idgen.NewULID()
	if _, err := s.db.Exec(ctx, `
		INSERT INTO file_sources (id, project_id, name, folder, mapping, interval_seconds) VALUES ($1,$2,$3,$4,$5,$6)`,
		id, project(ctx), in.Name, in.Folder, mapping, in.IntervalSeconds); err != nil {
		if strings.Contains(err.Error(), "file_sources_folder_key") || strings.Contains(err.Error(), "file_sources_project_id_name_key") {
			return src, &InputError{errors.New("a source with this name or folder already exists")}
		}
		return src, err
	}
	return s.Get(ctx, id)
}

// fileColumns are the columns scanFile reads, in its order.
const fileColumns = `id, name, folder, mapping, interval_seconds, active, last_run_at, COALESCE(last_error,''), last_files`

const selectFile = `SELECT ` + fileColumns + ` FROM file_sources`

func scanFile(r pgx.Row, extra ...any) (FileSource, error) {
	var f FileSource
	var m []byte
	dest := append([]any{&f.ID, &f.Name, &f.Folder, &m, &f.IntervalSeconds, &f.Active, &f.LastRunAt, &f.LastError, &f.LastFiles}, extra...)
	if err := r.Scan(dest...); err != nil {
		return f, err
	}
	return f, json.Unmarshal(m, &f.Mapping)
}

// Get returns one source of the project.
func (s *FileService) Get(ctx context.Context, id string) (FileSource, error) {
	f, err := scanFile(s.db.QueryRow(ctx, selectFile+` WHERE id=$1 AND project_id=$2`, id, project(ctx)))
	if errors.Is(err, pgx.ErrNoRows) {
		return f, ErrNotFound
	}
	return f, err
}

// List returns the project's sources.
func (s *FileService) List(ctx context.Context) ([]FileSource, error) {
	rows, err := s.db.Query(ctx, selectFile+` WHERE project_id=$1 ORDER BY name`, project(ctx))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []FileSource{}
	for rows.Next() {
		f, err := scanFile(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// Delete removes a source. Its folder and files are left in place.
func (s *FileService) Delete(ctx context.Context, id string) error {
	tag, err := s.db.Exec(ctx, `DELETE FROM file_sources WHERE id=$1 AND project_id=$2`, id, project(ctx))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// RunNow polls one source once.
func (s *FileService) RunNow(ctx context.Context, id string) (Summary, error) {
	f, err := s.Get(ctx, id)
	if err != nil {
		return Summary{}, err
	}
	var projectID string
	if err := s.db.QueryRow(ctx, `SELECT project_id FROM file_sources WHERE id=$1`, id).Scan(&projectID); err != nil {
		return Summary{}, err
	}
	return s.poll(ctx, f, projectID)
}

// poll ingests every settled file in the folder. A file that ingests without a
// service failure moves to processed/, whether or not some records were
// rejected (those are listed in last_error). A file that cannot be read or
// parsed, or whose ingest failed, moves to failed/ with a .error.txt beside it.
// Reading a file again would be harmless: record ids make it a duplicate.
func (s *FileService) poll(ctx context.Context, f FileSource, projectID string) (sum Summary, err error) {
	files := 0
	defer func() {
		msg := ""
		switch {
		case err != nil:
			msg = err.Error()
		case len(sum.Errors) > 0:
			msg = fmt.Sprintf("%d records skipped: %s", sum.Rejected, sum.Errors[0])
		}
		// An empty check keeps the last note about skipped records (it would
		// otherwise vanish on the next tick) but still clears a real error.
		_, _ = s.db.Exec(context.Background(), `
			UPDATE file_sources SET last_run_at = now(),
			  last_error = CASE WHEN $3 = 0 AND $2 = '' THEN
			                 CASE WHEN last_error LIKE '% skipped:%' THEN last_error ELSE NULL END
			               ELSE NULLIF($2,'') END,
			  last_files = CASE WHEN $3 = 0 AND $2 = '' THEN last_files ELSE $3 END
			WHERE id = $1`, f.ID, msg, files)
	}()

	dir := filepath.Join(s.root, f.Folder)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return sum, fmt.Errorf("read folder: %w", err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	ingestCtx := middleware.WithProjectID(ctx, projectID)

	for _, e := range entries {
		ext := strings.ToLower(filepath.Ext(e.Name()))
		if e.IsDir() || (ext != ".ndjson" && ext != ".jsonl" && ext != ".json") {
			continue
		}
		path := filepath.Join(dir, e.Name())
		info, err := e.Info()
		if err != nil || time.Since(info.ModTime()) < settleTime || !info.Mode().IsRegular() {
			continue
		}
		files++
		fileSum, ferr := s.ingestFile(ingestCtx, path, info.Size(), f)
		sum.Received += fileSum.Received
		sum.Accepted += fileSum.Accepted
		sum.Duplicate += fileSum.Duplicate
		sum.Quarantined += fileSum.Quarantined
		sum.Conflicts += fileSum.Conflicts
		sum.Rejected += fileSum.Rejected
		for _, m := range fileSum.Errors {
			if len(sum.Errors) < maxErrors {
				sum.Errors = append(sum.Errors, e.Name()+": "+m)
			}
		}
		dest := "processed"
		if ferr != nil {
			dest = "failed"
			_ = os.WriteFile(filepath.Join(dir, "failed", e.Name()+".error.txt"), []byte(ferr.Error()+"\n"), 0o640)
			if len(sum.Errors) < maxErrors {
				sum.Errors = append(sum.Errors, e.Name()+": "+ferr.Error())
			}
		}
		if err := os.Rename(path, filepath.Join(dir, dest, e.Name())); err != nil {
			return sum, fmt.Errorf("move %s: %w", e.Name(), err)
		}
	}
	return sum, nil
}

func (s *FileService) ingestFile(ctx context.Context, path string, size int64, f FileSource) (Summary, error) {
	var sum Summary
	if size > maxFileBytes {
		return sum, fmt.Errorf("file is larger than %d MB", maxFileBytes>>20)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return sum, err
	}
	records, err := decodeRecords(body)
	if err != nil {
		return sum, err
	}
	sum.Received = len(records)
	evs := make([]domain.EventInput, 0, len(records))
	labels := make([]string, 0, len(records))
	for i, r := range records {
		ev, mapErr := f.Mapping.ToEvent(r)
		if mapErr != nil {
			sum.addError(fmt.Sprintf("record %d: %v", i+1, mapErr))
			continue
		}
		if f.Mapping.Source == "" {
			ev.Source = "file:" + f.Name
		}
		evs = append(evs, ev)
		labels = append(labels, fmt.Sprintf("record %d", i+1))
	}
	return sum, IngestEvents(ctx, s.svc, evs, labels, &sum)
}

// Run polls every due source until ctx ends.
func (s *FileService) Run(ctx context.Context) {
	if !s.Enabled() {
		return
	}
	t := time.NewTicker(2 * time.Second)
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

// runDue claims each due source and polls it. The claim returns the source
// row, so each due source costs one statement before its poll, not two.
func (s *FileService) runDue(ctx context.Context) {
	rows, err := s.db.Query(ctx, `
		UPDATE file_sources SET last_run_at = now()
		 WHERE active AND (last_run_at IS NULL OR last_run_at + make_interval(secs => interval_seconds) <= now())
		RETURNING `+fileColumns+`, project_id`)
	if err != nil {
		s.log.Error().Err(err).Msg("claim file sources")
		return
	}
	type due struct {
		src     FileSource
		project string
	}
	var list []due
	for rows.Next() {
		var d due
		var err error
		if d.src, err = scanFile(rows, &d.project); err != nil {
			s.log.Error().Err(err).Msg("read claimed file source")
			continue
		}
		list = append(list, d)
	}
	rows.Close()
	for _, d := range list {
		if _, err := s.poll(ctx, d.src, d.project); err != nil {
			s.log.Warn().Err(err).Str("source", d.src.ID).Msg("file source poll failed")
		}
	}
}
