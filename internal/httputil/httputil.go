// Package httputil provides stateless HTTP utility helpers.
package httputil

import (
	"fmt"
	"strings"
	"time"

	"github.com/gofiber/fiber/v2"
)

// ExtractBearerToken pulls the token from an "Authorization: Bearer <token>" header.
func ExtractBearerToken(c *fiber.Ctx) string {
	auth := c.Get("Authorization")
	if strings.HasPrefix(auth, "Bearer ") {
		return strings.TrimPrefix(auth, "Bearer ")
	}
	return ""
}

// ParsePeriod parses RFC3339 period strings. Defaults to current calendar month when empty.
func ParsePeriod(startStr, endStr string) (time.Time, time.Time, error) {
	if startStr == "" || endStr == "" {
		now := time.Now().UTC()
		start := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
		end := start.AddDate(0, 1, 0)
		if startStr != "" {
			var err error
			start, err = time.Parse(time.RFC3339, startStr)
			if err != nil {
				return time.Time{}, time.Time{}, fmt.Errorf("period_start must be ISO8601")
			}
		}
		if endStr != "" {
			var err error
			end, err = time.Parse(time.RFC3339, endStr)
			if err != nil {
				return time.Time{}, time.Time{}, fmt.Errorf("period_end must be ISO8601")
			}
		}
		return start, end, nil
	}
	start, err := time.Parse(time.RFC3339, startStr)
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("period_start must be ISO8601")
	}
	end, err := time.Parse(time.RFC3339, endStr)
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("period_end must be ISO8601")
	}
	return start, end, nil
}
