package middleware

import (
	"errors"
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
//
// When the length is declared the body is read once into a buffer of its final
// size (one allocation, no copy) instead of through io.ReadAll's growing
// buffer, and handed to the request as its raw body, which the handlers own for
// the rest of the request as before.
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
		n := req.Header.ContentLength()
		if n > limit {
			c.Context().SetConnectionClose() // the body was not read: do not reuse the connection
			return tooLarge(c)
		}
		if req.IsBodyStream() {
			data, err := readBody(req.BodyStream(), n, limit)
			if errors.Is(err, errBodyTooLarge) {
				return tooLarge(c)
			}
			if err != nil {
				return apperr.WriteError(c, fiber.StatusBadRequest, "BAD_REQUEST", "Could not read the request body", "")
			}
			req.SetBodyRaw(data)
		}
		return c.Next()
	}
}

func tooLarge(c *fiber.Ctx) error {
	return apperr.WriteError(c, fiber.StatusRequestEntityTooLarge, "REQUEST_TOO_LARGE",
		"The request body is too large for this endpoint", "")
}

var errBodyTooLarge = errors.New("request body exceeds the limit")

// readBody reads a request body of declared length n (n >= 0), or of unknown
// length (n < 0) up to limit bytes. A declared body is read into a buffer of
// exactly n bytes; a body that ends early is an error, as io.ReadAll of the
// stream reported before. A chunked body has no size to presize with and is
// read with io.ReadAll, as before.
func readBody(r io.Reader, n, limit int) ([]byte, error) {
	if n >= 0 {
		data := make([]byte, n)
		if _, err := io.ReadFull(r, data); err != nil {
			return nil, err
		}
		return data, nil
	}
	data, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(data) > limit {
		return nil, errBodyTooLarge
	}
	return data, nil
}
