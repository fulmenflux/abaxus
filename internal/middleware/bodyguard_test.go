package middleware

import (
	"bytes"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

// serveGuarded sends one request with a streamed body (as the server receives
// every request) through BodyGuard(limit) to a handler that echoes the body
// length, and returns the status and the length the handler saw.
func serveGuarded(t *testing.T, limit int, path string, body []byte, declared int) (status int, seen int, closed bool) {
	t.Helper()
	app := fiber.New()
	app.Use(BodyGuard(limit, "/v1/import"))
	seen = -1
	handler := func(c *fiber.Ctx) error {
		seen = len(c.Body())
		return c.SendStatus(fiber.StatusNoContent)
	}
	app.Post("/v1/events/batch", handler)
	app.Post("/v1/import", handler)

	var fctx fasthttp.RequestCtx
	fctx.Request.Header.SetMethod(fiber.MethodPost)
	fctx.Request.SetRequestURI(path)
	fctx.Request.SetBodyStream(bytes.NewReader(body), declared)
	app.Handler()(&fctx)
	return fctx.Response.StatusCode(), seen, fctx.Response.ConnectionClose()
}

func TestBodyGuard(t *testing.T) {
	const limit = 1024
	body := func(n int) []byte { return bytes.Repeat([]byte("x"), n) }

	cases := []struct {
		name       string
		path       string
		size       int
		declared   int // -1: chunked
		wantStatus int
		wantSeen   int
		wantClose  bool
	}{
		{"declared, under the limit", "/v1/events/batch", 100, 100, fiber.StatusNoContent, 100, false},
		{"declared, exactly the limit", "/v1/events/batch", limit, limit, fiber.StatusNoContent, limit, false},
		{"declared, empty", "/v1/events/batch", 0, 0, fiber.StatusNoContent, 0, false},
		{"declared, over the limit, refused unread", "/v1/events/batch", limit + 1, limit + 1, fiber.StatusRequestEntityTooLarge, -1, true},
		{"chunked, under the limit", "/v1/events/batch", 700, -1, fiber.StatusNoContent, 700, false},
		{"chunked, exactly the limit", "/v1/events/batch", limit, -1, fiber.StatusNoContent, limit, false},
		{"chunked, over the limit", "/v1/events/batch", limit + 1, -1, fiber.StatusRequestEntityTooLarge, -1, false},
		{"big-body path is not limited", "/v1/import", 10 * limit, 10 * limit, fiber.StatusNoContent, 10 * limit, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, seen, closed := serveGuarded(t, limit, tc.path, body(tc.size), tc.declared)
			require.Equal(t, tc.wantStatus, status)
			require.Equal(t, tc.wantSeen, seen)
			require.Equal(t, tc.wantClose, closed)
		})
	}
}

// A body that ends before its declared length is a bad request, and the
// handler never sees a partial body.
func TestBodyGuardTruncatedBody(t *testing.T) {
	app := fiber.New()
	app.Use(BodyGuard(1024))
	reached := false
	app.Post("/v1/events", func(c *fiber.Ctx) error { reached = true; return nil })

	var fctx fasthttp.RequestCtx
	fctx.Request.Header.SetMethod(fiber.MethodPost)
	fctx.Request.SetRequestURI("/v1/events")
	fctx.Request.SetBodyStream(bytes.NewReader([]byte("12345")), 10)
	app.Handler()(&fctx)
	require.Equal(t, fiber.StatusBadRequest, fctx.Response.StatusCode())
	require.False(t, reached)
}
