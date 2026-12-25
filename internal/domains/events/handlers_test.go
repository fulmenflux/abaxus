package events

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// The single-event answer used to be a map; clients may compare bytes, so the
// struct that replaced it must encode identically in every case.
func TestIngestResponseEncodesLikeTheMap(t *testing.T) {
	cases := []struct {
		got  ingestResponse
		want map[string]any
	}{
		{ingestResponse{EventID: "e1", Status: "accepted"}, map[string]any{"event_id": "e1", "status": "accepted"}},
		{ingestResponse{EventID: "e2", Status: "quarantined"}, map[string]any{"event_id": "e2", "status": "quarantined"}},
		{ingestResponse{EventID: "e3", Idempotent: true}, map[string]any{"event_id": "e3", "idempotent": true}},
	}
	for _, tc := range cases {
		got, err := json.Marshal(tc.got)
		require.NoError(t, err)
		want, err := json.Marshal(tc.want)
		require.NoError(t, err)
		require.Equal(t, string(want), string(got))
	}
}
