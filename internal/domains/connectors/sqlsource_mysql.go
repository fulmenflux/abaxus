package connectors

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// mysqlConfig turns mysql://user:pass@host:3306/db into a driver config.
func mysqlConfig(dsn string) (*mysql.Config, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return nil, fmt.Errorf("connection string: %w", err)
	}
	cfg := mysql.NewConfig()
	cfg.User = u.User.Username()
	cfg.Passwd, _ = u.User.Password()
	cfg.Net = "tcp"
	cfg.Addr = u.Host
	if !strings.Contains(cfg.Addr, ":") {
		cfg.Addr += ":3306"
	}
	cfg.DBName = strings.TrimPrefix(u.Path, "/")
	cfg.ParseTime = true
	cfg.Timeout = 10 * time.Second
	if tls := u.Query().Get("tls"); tls != "" {
		cfg.TLSConfig = tls
	}
	return cfg, nil
}

// fetchMySQL is fetchPostgres for MySQL. Rows become JSON objects here, since
// MySQL has no row-to-JSON for an arbitrary result.
func fetchMySQL(ctx context.Context, dsn, userQuery, cursorColumn string, cursor *string, limit int) ([]row, error) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	cfg, err := mysqlConfig(dsn)
	if err != nil {
		return nil, err
	}
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)

	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	_, _ = tx.ExecContext(ctx, "SET SESSION MAX_EXECUTION_TIME = 30000")

	q := "SELECT q.*, CAST(q.`" + cursorColumn + "` AS CHAR) AS `__cursor` FROM (" + userQuery + ") AS q"
	var args []any
	if cursor != nil {
		q += " WHERE q.`" + cursorColumn + "` >= ?"
		args = append(args, *cursor)
	}
	q += " ORDER BY q.`" + cursorColumn + "` LIMIT " + fmt.Sprint(limit)

	rs, err := tx.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}
	defer func() { _ = rs.Close() }()
	cols, err := rs.Columns()
	if err != nil {
		return nil, err
	}
	var out []row
	for rs.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rs.Scan(ptrs...); err != nil {
			return nil, err
		}
		rec := map[string]any{}
		var cur *string
		for i, c := range cols {
			if c == "__cursor" {
				if b, ok := vals[i].([]byte); ok {
					s := string(b)
					cur = &s
				}
				continue
			}
			rec[c] = jsonValue(vals[i])
		}
		if cur == nil {
			return nil, fmt.Errorf("cursor column %q is NULL in a row; it must never be NULL", cursorColumn)
		}
		out = append(out, row{rec: rec, cur: *cur})
	}
	return out, rs.Err()
}

var plainNumber = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?$`)

// jsonValue makes a driver value JSON-friendly and keeps numbers exact.
func jsonValue(v any) any {
	switch t := v.(type) {
	case []byte:
		s := string(t)
		// DECIMAL and integer columns arrive as bytes in text protocol: keep a
		// number a number, but leave "007" and other text alone.
		if plainNumber.MatchString(s) {
			return json.Number(s)
		}
		return s
	case time.Time:
		return t.UTC().Format(time.RFC3339Nano)
	}
	return v
}
