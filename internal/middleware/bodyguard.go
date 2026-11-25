package middleware

import (
	"io"

	"github.com/abaxus/abaxus-api/internal/apperr"
	"github.com/gofiber/fiber/v2"
)

// BodyGuard keeps the small request limit on every route except the ones that
// take big bodies.
//
// The server streams request bodies and allows a large limit, so that one
// import endpoint can take a whole project. This guard then enforces the small
// limit everywhere else: by the declared length when there is one, and by
// reading at most limit+1 bytes when the body is chunked. A body over the limit
// is refused before any handler or authentication reads it into memory.
func BodyGuard(limit int, bigBodyPaths ...string) fiber.Handler {
	big := map[string]bool{}
	for _, p := range bigBodyPaths {
		big[p] = true
	}
	return func(c *fiber.Ctx) error {
		if big[c.Path()] {
			return c.Next()
		}
		req := c.Request()
		if n := req.Header.ContentLength(); n > limit {
			c.Context().SetConnectionClose() // the body was not read: do not reuse the connection
			return apperr.WriteError(c, fiber.StatusRequestEntityTooLarge, "REQUEST_TOO_LARGE",
				"The request body is too large for this endpoint", "")
		}
		if req.IsBodyStream() {
			data, err := io.ReadAll(io.LimitReader(req.BodyStream(), int64(limit)+1))
			if err != nil {
				return apperr.WriteError(c, fiber.StatusBadRequest, "BAD_REQUEST", "Could not read the request body", "")
			}
			if len(data) > limit {
				return apperr.WriteError(c, fiber.StatusRequestEntityTooLarge, "REQUEST_TOO_LARGE",
					"The request body is too large for this endpoint", "")
			}
			req.SetBodyRaw(data)
		}
		return c.Next()
	}
}
