// Package validation holds the error type shared by domain validators so
// handlers and the manifest applier report problems the same way.
package validation

// FieldError is a validation failure on one field.
type FieldError struct {
	Field   string
	Message string
}

func (e *FieldError) Error() string {
	if e.Field == "" {
		return e.Message
	}
	return e.Field + ": " + e.Message
}

// Errorf builds a FieldError.
func Errorf(field, msg string) *FieldError { return &FieldError{Field: field, Message: msg} }
