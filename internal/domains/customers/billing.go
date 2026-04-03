// Package customers handles customer CRUD and logo storage.
package customers

import "fmt"

// nullableString returns nil if s is empty, otherwise &s — for optional TEXT columns.
func nullableString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// nullableInt returns nil if n is 0, otherwise &n — for optional INT columns.
func nullableInt(n int) *int {
	if n == 0 {
		return nil
	}
	return &n
}

// validateStatusTransition returns an error if the transition is not allowed.
// Allowed: active→inactive, active→suspended, suspended→active. inactive is terminal.
func validateStatusTransition(current, next string) error {
	switch current {
	case "active":
		if next == "inactive" || next == "suspended" {
			return nil
		}
	case "suspended":
		if next == "active" {
			return nil
		}
	}
	return fmt.Errorf("cannot transition status from %q to %q", current, next)
}
