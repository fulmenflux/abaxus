package events

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testNow = time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)

func input(mod func(*domain.EventInput)) domain.EventInput {
	in := domain.EventInput{
		ID: "evt-1", Type: "api_calls", Subject: "cus-1",
		Data: domain.EventData{Value: decimal.NewFromInt(1)},
	}
	if mod != nil {
		mod(&in)
	}
	return in
}

func TestValidateInput(t *testing.T) {
	tests := []struct {
		name      string
		mod       func(*domain.EventInput)
		wantField string // empty means valid
	}{
		{"valid", nil, ""},
		{"missing id", func(i *domain.EventInput) { i.ID = "" }, "id"},
		{"missing type", func(i *domain.EventInput) { i.Type = "" }, "type"},
		{"missing subject", func(i *domain.EventInput) { i.Subject = "" }, "subject"},
		{"bad specversion", func(i *domain.EventInput) { i.SpecVersion = "2.0" }, "specversion"},
		{"bad time", func(i *domain.EventInput) { i.Time = "yesterday" }, "time"},
		{"source too long", func(i *domain.EventInput) {
			b := make([]byte, maxSourceLen+1)
			for k := range b {
				b[k] = 'a'
			}
			i.Source = string(b)
		}, "source"},
		{"value at the DECIMAL(20,10) limit", func(i *domain.EventInput) { i.Data.Value = decimal.New(1, 10) }, "data.value"},
		{"negative value beyond the limit", func(i *domain.EventInput) { i.Data.Value = decimal.New(-1, 10) }, "data.value"},
		{"value just inside the limit", func(i *domain.EventInput) { i.Data.Value, _ = decimal.NewFromString("9999999999.9999999999") }, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			evt, err := validateInput(input(tc.mod), "proj_a", testNow)
			if tc.wantField != "" {
				require.NotNil(t, err)
				assert.Equal(t, tc.wantField, err.Field)
				return
			}
			require.Nil(t, err)
			assert.NotNil(t, evt)
		})
	}
}

// The channel an event arrives through must never leak into its identity.
func TestValidateInput_SourceDefaultsToAConstant(t *testing.T) {
	evt, err := validateInput(input(nil), "proj_a", testNow)
	require.Nil(t, err)
	assert.Equal(t, domain.DefaultEventSource, evt.Source)

	evt, err = validateInput(input(func(i *domain.EventInput) { i.Source = "billing-svc" }), "proj_a", testNow)
	require.Nil(t, err)
	assert.Equal(t, "billing-svc", evt.Source, "a producer-supplied source is kept")
}

func TestValidateInput_TimeDefaultsToNowAndIsUTC(t *testing.T) {
	evt, err := validateInput(input(nil), "proj_a", testNow)
	require.Nil(t, err)
	assert.Equal(t, testNow, evt.Time)

	evt, err = validateInput(input(func(i *domain.EventInput) { i.Time = "2026-11-01T12:00:00+02:00" }), "proj_a", testNow)
	require.Nil(t, err)
	assert.Equal(t, time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC), evt.Time)
	assert.Equal(t, time.UTC, evt.Time.Location())
}

func TestPayloadHash(t *testing.T) {
	hash := func(mod func(*domain.EventInput)) string {
		evt, err := validateInput(input(mod), "proj_a", testNow)
		require.Nil(t, err)
		return evt.PayloadHash
	}
	base := hash(nil)

	t.Run("is stable", func(t *testing.T) { assert.Equal(t, base, hash(nil)) })

	t.Run("ignores time: a re-stamped retry is a duplicate, not a conflict", func(t *testing.T) {
		assert.Equal(t, base, hash(func(i *domain.EventInput) { i.Time = "2026-11-24T10:00:01Z" }))
	})

	t.Run("ignores the producer's source and id", func(t *testing.T) {
		assert.Equal(t, base, hash(func(i *domain.EventInput) { i.Source = "other"; i.ID = "other" }))
	})

	t.Run("ignores property key order", func(t *testing.T) {
		a := hash(func(i *domain.EventInput) { i.Data.Properties = json.RawMessage(`{"model":"large","region":"eu"}`) })
		b := hash(func(i *domain.EventInput) {
			i.Data.Properties = json.RawMessage(`{ "region": "eu", "model": "large" }`)
		})
		assert.Equal(t, a, b)
	})

	t.Run("ignores decimal formatting", func(t *testing.T) {
		a := hash(func(i *domain.EventInput) { i.Data.Value = decimal.RequireFromString("1") })
		b := hash(func(i *domain.EventInput) { i.Data.Value = decimal.RequireFromString("1.0000") })
		assert.Equal(t, a, b)
	})

	for name, mod := range map[string]func(*domain.EventInput){
		"value":        func(i *domain.EventInput) { i.Data.Value = decimal.NewFromInt(2) },
		"subject":      func(i *domain.EventInput) { i.Subject = "cus-2" },
		"type":         func(i *domain.EventInput) { i.Type = "tokens" },
		"subscription": func(i *domain.EventInput) { i.Data.SubscriptionID = "sub-1" },
		"properties":   func(i *domain.EventInput) { i.Data.Properties = json.RawMessage(`{"model":"small"}`) },
	} {
		t.Run("changes with "+name, func(t *testing.T) { assert.NotEqual(t, base, hash(mod)) })
	}
}
