// Package apperr provides HTTP error and JSON response helpers for fiber handlers.
package apperr

import (
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/abaxus/abaxus-api/internal/domain"
	gojson "github.com/goccy/go-json"
	"github.com/gofiber/fiber/v2"
)

const requestIDKey = "request_id"

// RequestID returns the request ID stored in fiber locals.
func RequestID(c *fiber.Ctx) string {
	if v, ok := c.Locals(requestIDKey).(string); ok {
		return v
	}
	return ""
}

// WriteJSON sends a JSON response with the given status code.
func WriteJSON(c *fiber.Ctx, status int, v any) error {
	return c.Status(status).JSON(v)
}

// WriteError sends a structured API error response.
func WriteError(c *fiber.Ctx, status int, code, message, field string) error {
	return c.Status(status).JSON(domain.APIErrorResponse{
		Error: domain.APIError{
			Code:             code,
			Message:          message,
			Field:            field,
			RequestID:        RequestID(c),
			DocumentationURL: fmt.Sprintf("https://docs.platform.com/errors/%s", code),
		},
	})
}

// ReadJSON decodes the request body into v. Returns false and writes a 400 on failure.
func ReadJSON(c *fiber.Ctx, v any) bool {
	if err := json.Unmarshal(c.Body(), v); err != nil {
		_ = c.Status(fiber.StatusBadRequest).JSON(domain.APIErrorResponse{
			Error: domain.APIError{
				Code:             "VALIDATION_ERROR",
				Message:          "Invalid JSON: " + err.Error(),
				RequestID:        RequestID(c),
				DocumentationURL: "https://docs.platform.com/errors/VALIDATION_ERROR",
			},
		})
		return false
	}
	return true
}

// ReadJSONFast decodes the request body like ReadJSON, with goccy/go-json,
// which decodes an event batch faster than encoding/json. It is used only on
// the ingest endpoints, where decoding was a third of the API's CPU
// (knowledge/performance, step 5).
//
// encoding/json stays the authority. goccy is more lenient than the JSON
// specification (it accepts a trailing comma or single quotes) and keeps
// invalid UTF-8 bytes that encoding/json replaces with U+FFFD, which would
// change an event's identity. So goccy decodes only bodies that are valid
// UTF-8 and valid JSON; every other body, and any body goccy rejects, goes
// to ReadJSON, which writes the same 400 answer, byte for byte.
// FuzzReadJSONFast checks that both paths decode every body to the same value.
func ReadJSONFast[T any](c *fiber.Ctx, v *T) bool {
	if decodeFast(c.Body(), v) == nil {
		return true
	}
	var zero T
	*v = zero
	return ReadJSON(c, v)
}

var errNotFast = errors.New("apperr: body left to encoding/json")

// decodeFast decodes body with goccy when that gives what encoding/json
// would, and returns an error otherwise (v may then be partly written).
func decodeFast(body []byte, v any) error {
	if !utf8.Valid(body) || !json.Valid(body) {
		return errNotFast
	}
	return gojson.UnmarshalNoEscape(body, v)
}
