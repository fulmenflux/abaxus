// Package apperr provides HTTP error and JSON response helpers for fiber handlers.
package apperr

import (
	"encoding/json"
	"fmt"

	"github.com/abaxus/abaxus-api/internal/domain"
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
