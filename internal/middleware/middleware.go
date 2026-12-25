// Package middleware provides fiber middleware: RequestID, Logging, Auth, Recovery.
package middleware

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/httputil"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

const apiKeyLocalsKey = "api_key"

// Middleware holds the dependencies used by the middleware layer.
type Middleware struct {
	db        *pgxpool.Pool
	log       zerolog.Logger
	metrics   *observability.Metrics
	masterKey string
	keys      *keyCache // nil when security.api_key_cache_seconds is 0
}

// New creates a Middleware from the application container.
func New(app *container.App) *Middleware {
	return &Middleware{
		db:        app.DB,
		log:       app.Log,
		metrics:   app.Metrics,
		masterKey: app.Cfg.Security.MasterKey,
		keys:      newKeyCache(time.Duration(app.Cfg.Security.APIKeyCacheSeconds)*time.Second, time.Now),
	}
}

// RequestID injects or propagates X-Request-ID.
func (m *Middleware) RequestID(c *fiber.Ctx) error {
	rid := c.Get("X-Request-ID")
	if rid == "" {
		rid = "req_" + idgen.NewULID()
	}
	c.Locals("request_id", rid)
	c.Set("X-Request-ID", rid)
	return c.Next()
}

// Logging emits a structured access log entry after each request.
//
// The metric is labelled with the route pattern (/v1/customers/:id), not the
// request path, so the number of series is bounded by the number of routes:
// with raw paths every customer id and every scanner probe made a new series
// (audit M-01). A path that matches no route is labelled "unmatched".
func (m *Middleware) Logging(c *fiber.Ctx) error {
	start := time.Now()
	err := c.Next()
	dur := time.Since(start)

	// A returned error is turned into the response by the error handler after
	// this middleware, so the status is taken from the error.
	status := c.Response().StatusCode()
	var fe *fiber.Error
	if errors.As(err, &fe) {
		status = fe.Code
	} else if err != nil {
		status = fiber.StatusInternalServerError
	}

	m.log.Info().
		Str("method", c.Method()).
		Str("path", c.Path()).
		Int("status", status).
		Dur("duration", dur).
		Str("request_id", apperr.RequestID(c)).
		Msg("request")

	m.metrics.APIDuration.
		WithLabelValues(routeLabel(c, fe), c.Method(), strconv.Itoa(status)).
		Observe(dur.Seconds())

	return err
}

// routeLabel is the metric label of the request's route.
func routeLabel(c *fiber.Ctx, fe *fiber.Error) string {
	if fe != nil && fe.Code == fiber.StatusNotFound && c.Route().Path == "/" {
		return "unmatched" // fiber's router found no route; Route() is this middleware's
	}
	return c.Route().Path
}

// Auth validates the Bearer token. The master key bypasses the DB lookup and
// injects no project_id (superadmin — sees all projects). API keys carry a
// project_id that is injected into the request context for downstream filtering.
func (m *Middleware) Auth(c *fiber.Ctx) error {
	token := httputil.ExtractBearerToken(c)
	if token == "" {
		return apperr.WriteError(c, fiber.StatusUnauthorized, "UNAUTHORIZED",
			"Missing or invalid Authorization header", "")
	}

	if token == m.masterKey {
		// Master key: superadmin by default (no filter), but if the caller sends
		// X-Project-ID the request is scoped to that project. This lets the UI
		// switch project context without issuing per-project API keys.
		c.Locals(apiKeyLocalsKey, &domain.APIKey{KeyType: "secret", Name: "master"})
		// c.Get returns a string that points into fasthttp's request buffer, which is reused once the handler
		// returns. The project is read after that (audit entries are written asynchronously), so copy it.
		if pid := strings.Clone(c.Get("X-Project-ID")); pid != "" {
			c.SetUserContext(WithProjectID(c.UserContext(), pid))
		}
		return c.Next()
	}

	hash := idgen.HashKey(token)
	key, ok := m.keys.get(hash)
	if !ok {
		var err error
		if key, err = m.lookupKey(c.UserContext(), hash); err != nil {
			return apperr.WriteError(c, fiber.StatusUnauthorized, "UNAUTHORIZED", "Invalid API key", "")
		}
	}
	if key == nil {
		return apperr.WriteError(c, fiber.StatusUnauthorized, "UNAUTHORIZED", "Invalid API key", "")
	}

	c.Locals(apiKeyLocalsKey, key)
	// Inject project_id into the Go context so all downstream services and
	// repositories can scope queries without touching handler signatures.
	c.SetUserContext(WithProjectID(c.UserContext(), key.ProjectID))
	return c.Next()
}

// lookupKey reads the key with this hash from the database and caches the
// answer. It returns nil and no error for a key that does not exist or is
// inactive; a database error is returned and not cached.
func (m *Middleware) lookupKey(ctx context.Context, hash string) (*domain.APIKey, error) {
	var key domain.APIKey
	err := m.db.QueryRow(ctx,
		`SELECT id, name, prefix, key_hash, key_type, active, project_id, created_at
		 FROM api_keys WHERE key_hash = $1`, hash,
	).Scan(&key.ID, &key.Name, &key.Prefix, &key.KeyHash, &key.KeyType, &key.Active, &key.ProjectID, &key.CreatedAt)
	switch {
	case errors.Is(err, pgx.ErrNoRows) || (err == nil && !key.Active):
		m.keys.putBad(hash)
		return nil, nil
	case err != nil:
		return nil, err
	}
	m.keys.putKey(hash, &key)
	return &key, nil
}

// Recovery catches panics and returns a 500.
func (m *Middleware) Recovery(c *fiber.Ctx) error {
	defer func() {
		if rec := recover(); rec != nil {
			m.log.Error().Interface("panic", rec).Str("path", c.Path()).Msg("panic recovered")
			_ = apperr.WriteError(c, fiber.StatusInternalServerError, "INTERNAL_ERROR",
				"An unexpected error occurred", "")
		}
	}()
	return c.Next()
}

// RequireSecret rejects publishable-key requests to admin endpoints.
// It is a package-level function (no receiver) since it reads only from locals.
func RequireSecret(c *fiber.Ctx) error {
	key, _ := c.Locals(apiKeyLocalsKey).(*domain.APIKey)
	if key != nil && key.KeyType == "publishable" {
		return apperr.WriteError(c, fiber.StatusForbidden, "FORBIDDEN",
			"This endpoint requires a secret API key", "")
	}
	return c.Next()
}

// KeyTypeReadOnly is a key that can read and ask questions but not change anything.
const KeyTypeReadOnly = "read"

// readOnlyPOSTs are POST endpoints that only compute or answer. A read-only
// key may call them. /v1/mcp is here because the MCP server itself hides and
// refuses every tool that changes something for such a key.
var readOnlyPOSTs = map[string]bool{
	"/v1/mcp":               true,
	"/v1/decisions/check":   true,
	"/v1/pricing/calculate": true,
	"/v1/pricing/preview":   true,
	"/v1/usage/compute":     true,
	"/v1/usage/verify":      true,
}

// ReadOnlyGuard stops a read-only key from changing anything: it allows GET and
// HEAD and the question-answering POSTs above, and refuses the rest. It runs on
// the whole /v1 group, so ingest endpoints are covered too.
func ReadOnlyGuard(c *fiber.Ctx) error {
	key, _ := c.Locals(apiKeyLocalsKey).(*domain.APIKey)
	if key == nil || key.KeyType != KeyTypeReadOnly {
		return c.Next()
	}
	switch c.Method() {
	case fiber.MethodGet, fiber.MethodHead, fiber.MethodOptions:
		return c.Next()
	}
	if c.Method() == fiber.MethodPost && readOnlyPOSTs[c.Path()] {
		return c.Next()
	}
	return apperr.WriteError(c, fiber.StatusForbidden, "READ_ONLY_KEY",
		"This key is read-only and cannot change anything", "")
}

// GetAPIKey is a convenience helper that returns the authenticated key from locals.
// Returns nil if auth has not run or the key is missing.
func GetAPIKey(c *fiber.Ctx) *domain.APIKey {
	key, _ := c.Locals(apiKeyLocalsKey).(*domain.APIKey)
	return key
}
