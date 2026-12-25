package middleware

// Benchmarks of the hot ingest path. They are the micro measurements of the
// performance steps (knowledge/performance/02.action-plan.md): run with
// go test -run '^$' -bench . -benchmem -count 10 and compare with benchstat.

import (
	"bytes"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/valyala/fasthttp"
)

// benchBodyGuard drives BodyGuard through a real fiber handler chain with a
// streamed request body, which is how the server receives every request
// (StreamRequestBody is on). size is the body length; declared says whether
// the request carries a Content-Length or is chunked.
func benchBodyGuard(b *testing.B, size int, declared bool) {
	app := fiber.New()
	app.Use(BodyGuard(1 << 20))
	app.Post("/v1/events/batch", func(c *fiber.Ctx) error {
		if len(c.Body()) != size {
			b.Fatalf("handler saw %d bytes, want %d", len(c.Body()), size)
		}
		return c.SendStatus(fiber.StatusNoContent)
	})
	h := app.Handler()
	body := bytes.Repeat([]byte("a"), size)
	n := -1
	if declared {
		n = size
	}
	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var fctx fasthttp.RequestCtx
		fctx.Request.Header.SetMethod(fiber.MethodPost)
		fctx.Request.SetRequestURI("/v1/events/batch")
		fctx.Request.SetBodyStream(bytes.NewReader(body), n)
		h(&fctx)
		if fctx.Response.StatusCode() != fiber.StatusNoContent {
			b.Fatalf("status %d", fctx.Response.StatusCode())
		}
	}
}

func BenchmarkBodyGuard1KBDeclared(b *testing.B)   { benchBodyGuard(b, 1<<10, true) }
func BenchmarkBodyGuard150KBDeclared(b *testing.B) { benchBodyGuard(b, 150<<10, true) }
func BenchmarkBodyGuard150KBChunked(b *testing.B)  { benchBodyGuard(b, 150<<10, false) }
