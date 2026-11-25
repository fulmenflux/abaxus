package test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func (s *ingestStack) get(t *testing.T, path string) map[string]any {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("Authorization", "Bearer "+testMasterKey)
	resp, err := s.app.Test(req, 20000)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode, path)
	var out map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
	return out
}

// TestIngestStatusEndpoints checks that the read-only health views the UI
// depends on report what the ingest path recorded.
func TestIngestStatusEndpoints(t *testing.T) {
	st := startIngestStacks(t)["direct"]
	customer, id := st.nextID("cust"), st.nextID("evt")

	code, _ := st.post(t, "/v1/events", ev(id, customer, 1))
	require.Equal(t, http.StatusAccepted, code)
	// Same id, different content: a conflict.
	code, _ = st.post(t, "/v1/events", ev(id, customer, 2))
	require.Equal(t, http.StatusConflict, code)

	t.Run("anomalies lists the rejected payload", func(t *testing.T) {
		rows, ok := st.get(t, "/v1/ingest/anomalies")["data"].([]any)
		require.True(t, ok)
		var found bool
		for _, r := range rows {
			row := r.(map[string]any)
			if row["event_id"] == id {
				found = true
				assert.Equal(t, "payload_conflict", row["kind"])
				assert.NotEmpty(t, row["payload"])
			}
		}
		assert.True(t, found, "conflict for %s not listed", id)
	})

	t.Run("status counts the conflict and an empty queue", func(t *testing.T) {
		s := st.get(t, "/v1/ingest/status?hours=24")
		assert.GreaterOrEqual(t, s["conflicts"], float64(1))
		assert.GreaterOrEqual(t, s["events"], float64(1))
		queue := s["queue"].(map[string]any)
		assert.Equal(t, float64(0), queue["dead"])
	})

	t.Run("quarantine answers with a list even when empty", func(t *testing.T) {
		_, ok := st.get(t, "/v1/ingest/quarantine")["data"].([]any)
		assert.True(t, ok)
	})
}
