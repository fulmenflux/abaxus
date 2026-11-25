package events

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/idgen"
	"github.com/shopspring/decimal"
)

const maxSourceLen = 256

// maxEventValue is the exclusive upper bound of |value| (DECIMAL(20,10)).
var maxEventValue = decimal.New(1, 10)

// validateInput parses and validates a CloudEvents envelope and returns a
// ready-to-store Event. It performs no I/O. projectID comes from the
// authenticated API key.
//
// The idempotency identity is (project, source, id). A missing source becomes
// domain.DefaultEventSource, never the name of the endpoint, so the same event
// sent through any channel is one event.
func validateInput(input domain.EventInput, projectID string, now time.Time) (*domain.Event, *domain.APIError) {
	if input.Subject == "" {
		return nil, &domain.APIError{Code: "VALIDATION_ERROR", Message: "subject is required", Field: "subject"}
	}
	if input.Type == "" {
		return nil, &domain.APIError{Code: "VALIDATION_ERROR", Message: "type is required", Field: "type"}
	}
	if input.ID == "" {
		return nil, &domain.APIError{Code: "VALIDATION_ERROR", Message: "id is required", Field: "id"}
	}
	if len(input.Source) > maxSourceLen {
		return nil, &domain.APIError{Code: "VALIDATION_ERROR", Message: "source is too long", Field: "source"}
	}

	// events.value is DECIMAL(20,10). Reject out-of-range values here: left to
	// the database they would fail a whole group-commit transaction.
	if input.Data.Value.Abs().GreaterThanOrEqual(maxEventValue) {
		return nil, &domain.APIError{Code: "VALIDATION_ERROR",
			Message: "data.value is out of range (must be below 10000000000)", Field: "data.value"}
	}

	specVersion := input.SpecVersion
	if specVersion == "" {
		specVersion = "1.0"
	} else if specVersion != "1.0" {
		return nil, &domain.APIError{Code: "VALIDATION_ERROR", Message: "specversion must be 1.0", Field: "specversion"}
	}

	source := input.Source
	if source == "" {
		source = domain.DefaultEventSource
	}

	ts := now
	if input.Time != "" {
		var err error
		ts, err = time.Parse(time.RFC3339, input.Time)
		if err != nil {
			ts, err = time.Parse(time.RFC3339Nano, input.Time)
			if err != nil {
				return nil, &domain.APIError{Code: "VALIDATION_ERROR", Message: "time must be ISO8601", Field: "time"}
			}
		}
		ts = ts.UTC()
	}

	return &domain.Event{
		Seq:         idgen.NewULID(),
		ID:          input.ID,
		Source:      source,
		SpecVersion: specVersion,
		Type:        input.Type,
		Subject:     input.Subject,
		Time:        ts,
		ReceivedAt:  now,
		ProjectID:   projectID,
		Data:        input.Data,
		PayloadHash: payloadHash(input),
	}, nil
}

// payloadHash fingerprints what makes two events with the same id "the same
// event": type, subject, subscription, value and properties. The time is
// deliberately NOT part of it: producers commonly re-stamp a retry, and a
// retry with a new timestamp must be a duplicate, not a conflict. Properties
// are canonicalised so key order cannot cause a false conflict.
func payloadHash(in domain.EventInput) string {
	h := sha256.New()
	write := func(s string) {
		_, _ = h.Write([]byte(s))
		_, _ = h.Write([]byte{0})
	}
	write(in.Type)
	write(in.Subject)
	write(in.Data.SubscriptionID)
	write(in.Data.Value.String())
	write(canonicalJSON(in.Data.Properties))
	return hex.EncodeToString(h.Sum(nil)[:16])
}

func canonicalJSON(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return string(raw)
	}
	b, err := json.Marshal(v) // map keys are emitted sorted
	if err != nil {
		return string(raw)
	}
	return string(b)
}

// PayloadHashOf is the content fingerprint of a stored event, computed the
// same way as at ingest. Import uses it so an imported event conflicts with
// a later re-send exactly as the original would have.
func PayloadHashOf(e domain.Event) string {
	return payloadHash(domain.EventInput{
		Type: e.Type, Subject: e.Subject,
		Data: domain.EventData{SubscriptionID: e.Data.SubscriptionID, Value: e.Data.Value, Properties: e.Data.Properties},
	})
}
