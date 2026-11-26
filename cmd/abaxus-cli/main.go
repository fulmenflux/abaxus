// Command abaxus-cli is the operator's tool for an ABAXUS instance.
//
//	abaxus-cli apply     -f project.yaml [--dry-run]   set up metrics and plans from a manifest (API)
//	abaxus-cli manifest                                print the project as a manifest (API)
//	abaxus-cli export    [--project ID] [-o file]      write the project as a bundle (database)
//	abaxus-cli import    [--project ID] -f file [--dry-run]   load a bundle (database)
//
// API commands use ABAXUS_API_URL (default http://localhost:8080), ABAXUS_API_KEY
// and optionally ABAXUS_PROJECT. Database commands use DATABASE_URL.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/migrations"
	"github.com/abaxus/abaxus-api/internal/pgdb"
	"github.com/abaxus/abaxus-api/internal/portability"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "apply":
		err = apply(os.Args[2:])
	case "manifest":
		err = manifest()
	case "export":
		err = export(os.Args[2:])
	case "import":
		err = importBundle(os.Args[2:])
	case "-h", "--help", "help":
		usage()
		return
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `abaxus-cli: operate an ABAXUS instance

  apply    -f project.yaml [--dry-run]            set up metrics and plans from a manifest (API)
  manifest                                        print the project as a manifest (API)
  export   [--project ID] [-o file]               write the project as a bundle (database)
  import   [--project ID] -f file [--dry-run]     load a bundle into a project (database)

API commands: ABAXUS_API_URL, ABAXUS_API_KEY, optional ABAXUS_PROJECT.
Database commands: DATABASE_URL.
`)
}

// ── API commands ─────────────────────────────────────────────────────────────

func apiDo(method, path string, body io.Reader, contentType string) (int, []byte, error) {
	base := strings.TrimRight(envOr("ABAXUS_API_URL", "http://localhost:8080"), "/")
	key := os.Getenv("ABAXUS_API_KEY")
	if key == "" {
		return 0, nil, errors.New("ABAXUS_API_KEY is not set")
	}
	u, err := url.Parse(base + path)
	if err != nil {
		return 0, nil, err
	}
	req, err := http.NewRequest(method, u.String(), body)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+key)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if p := os.Getenv("ABAXUS_PROJECT"); p != "" {
		req.Header.Set("X-Project-ID", p)
	}
	resp, err := (&http.Client{Timeout: 60 * time.Second}).Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	return resp.StatusCode, out, err
}

func apply(args []string) error {
	fs := flag.NewFlagSet("apply", flag.ExitOnError)
	file := fs.String("f", "", "manifest file (YAML or JSON)")
	dry := fs.Bool("dry-run", false, "show what would change, change nothing")
	_ = fs.Parse(args)
	if *file == "" {
		return errors.New("apply needs -f <manifest file>")
	}
	f, err := os.Open(*file)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	path := "/v1/manifest/apply"
	if *dry {
		path += "?dry_run=true"
	}
	code, out, err := apiDo(http.MethodPost, path, f, "application/yaml")
	if err != nil {
		return err
	}
	var rep struct {
		DryRun  bool `json:"dry_run"`
		Applied bool `json:"applied"`
		Results []struct {
			Kind, Key, Action, Detail, Version string
		} `json:"results"`
		Error struct{ Message string } `json:"error"`
	}
	if err := json.Unmarshal(out, &rep); err != nil {
		return fmt.Errorf("unexpected answer (HTTP %d): %s", code, out)
	}
	if rep.Error.Message != "" {
		return errors.New(rep.Error.Message)
	}
	for _, r := range rep.Results {
		line := fmt.Sprintf("%-10s %-8s %s", r.Action, r.Kind, r.Key)
		if r.Version != "" {
			line += " v" + r.Version
		}
		if r.Detail != "" {
			line += "  (" + r.Detail + ")"
		}
		fmt.Println(line)
	}
	switch {
	case code == http.StatusUnprocessableEntity:
		return errors.New("nothing was applied: fix the invalid or conflicting resources above")
	case rep.Applied:
		fmt.Println("applied")
	case rep.DryRun:
		fmt.Println("dry run: nothing changed")
	}
	return nil
}

func manifest() error {
	code, out, err := apiDo(http.MethodGet, "/v1/manifest", nil, "")
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("HTTP %d: %s", code, out)
	}
	_, err = os.Stdout.Write(out)
	return err
}

// ── Database commands ────────────────────────────────────────────────────────

func openDB(ctx context.Context) (*pgxpool.Pool, error) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return nil, errors.New("DATABASE_URL is not set")
	}
	pool, err := pgdb.New(ctx, dsn, pgdb.DefaultPoolOptions())
	if err != nil {
		return nil, err
	}
	return pool, migrations.Run(ctx, pool)
}

func export(args []string) error {
	fs := flag.NewFlagSet("export", flag.ExitOnError)
	project := fs.String("project", "proj_default", "project id to export")
	out := fs.String("o", "", "output file (default: standard output)")
	_ = fs.Parse(args)

	ctx := context.Background()
	db, err := openDB(ctx)
	if err != nil {
		return err
	}
	defer db.Close()

	w := io.Writer(os.Stdout)
	if *out != "" {
		f, err := os.Create(*out)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		w = f
	}
	counts, err := portability.Export(ctx, db, *project, w)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "exported project %s: %v\n", *project, counts)
	return nil
}

func importBundle(args []string) error {
	fs := flag.NewFlagSet("import", flag.ExitOnError)
	project := fs.String("project", "proj_default", "project id to import into (must exist)")
	file := fs.String("f", "", "bundle file")
	dry := fs.Bool("dry-run", false, "run everything and roll back, to see the report")
	_ = fs.Parse(args)
	if *file == "" {
		return errors.New("import needs -f <bundle file>")
	}
	f, err := os.Open(*file)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	b, err := portability.Read(f)
	if err != nil {
		return err
	}

	ctx := context.Background()
	db, err := openDB(ctx)
	if err != nil {
		return err
	}
	defer db.Close()

	rep, err := portability.Import(ctx, db, *project, b, *dry)
	printReport(rep)
	return err
}

func printReport(r portability.Report) {
	fmt.Printf("from project %s into %s\n", r.Source, r.Target)
	for kind, k := range r.Kinds {
		fmt.Printf("  %-24s added %-8d already there %d\n", kind, k.Added, k.Existed)
	}
	for _, c := range r.Checks {
		mark := "ok  "
		if !c.OK {
			mark = "FAIL"
		}
		fmt.Printf("  [%s] %s %s\n", mark, c.Name, c.Detail)
	}
	switch {
	case r.Committed:
		fmt.Println("imported")
	case r.DryRun:
		fmt.Println("dry run: nothing was imported")
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
