package test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rpc sends one JSON-RPC request to /v1/mcp and returns the decoded answer.
func (s *ingestStack) rpc(t *testing.T, id int, method string, params any) map[string]any {
	t.Helper()
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	code, out := s.call(t, "POST", "/v1/mcp", "", "application/json", b)
	require.Equal(t, http.StatusOK, code, string(out))
	var m map[string]any
	require.NoError(t, json.Unmarshal(out, &m))
	return m
}

// tool calls a tool and returns its text and error flag.
func (s *ingestStack) tool(t *testing.T, id int, name string, args any) (string, bool) {
	t.Helper()
	m := s.rpc(t, id, "tools/call", map[string]any{"name": name, "arguments": args})
	require.Nil(t, m["error"], "%v", m["error"])
	res := m["result"].(map[string]any)
	text := res["content"].([]any)[0].(map[string]any)["text"].(string)
	isErr, _ := res["isError"].(bool)
	return text, isErr
}

func TestMCPSetupFlow(t *testing.T) {
	st := startIngestStacks(t)["direct"]

	t.Run("a client can connect and see the tools", func(t *testing.T) {
		init := st.rpc(t, 1, "initialize", map[string]any{"protocolVersion": "2025-03-26", "capabilities": map[string]any{}})
		res := init["result"].(map[string]any)
		assert.Equal(t, "2025-03-26", res["protocolVersion"])
		assert.Contains(t, res["instructions"], "apply_manifest")

		code, _ := st.call(t, "POST", "/v1/mcp", "", "application/json",
			[]byte(`{"jsonrpc":"2.0","method":"notifications/initialized"}`))
		assert.Equal(t, http.StatusAccepted, code, "a notification gets no answer")

		list := st.rpc(t, 2, "tools/list", nil)["result"].(map[string]any)["tools"].([]any)
		names := map[string]bool{}
		for _, x := range list {
			tool := x.(map[string]any)
			names[tool["name"].(string)] = true
			assert.NotEmpty(t, tool["description"])
			assert.NotNil(t, tool["inputSchema"])
		}
		for _, want := range []string{"export_manifest", "apply_manifest", "ingest_event", "ingestion_status", "set_budget", "get_forecast", "check_decision"} {
			assert.True(t, names[want], want)
		}
	})

	const doc = "apiVersion: abaxus/v1\nmetrics:\n  - { key: mcp_tokens, display_name: Tokens, aggregation_type: sum }\n"

	t.Run("a model sets a project up: dry run, then apply", func(t *testing.T) {
		out, isErr := st.tool(t, 3, "apply_manifest", map[string]any{"manifest": doc, "dry_run": true})
		require.False(t, isErr, out)
		assert.Contains(t, out, `"create"`)
		assert.Equal(t, 0, st.count(t, `SELECT count(*) FROM metrics WHERE key='mcp_tokens'`), "a dry run changes nothing")

		out, isErr = st.tool(t, 4, "apply_manifest", map[string]any{"manifest": doc})
		require.False(t, isErr, out)
		assert.Contains(t, out, `"applied": true`)
		assert.Equal(t, 1, st.count(t, `SELECT count(*) FROM metrics WHERE key='mcp_tokens'`))

		out, _ = st.tool(t, 5, "export_manifest", map[string]any{})
		assert.Contains(t, out, "mcp_tokens")
	})

	t.Run("a model sends usage and checks it arrived", func(t *testing.T) {
		cust := st.nextID("mcp-cust")
		out, isErr := st.tool(t, 6, "ingest_event", map[string]any{"id": "m-1", "metric": "mcp_tokens", "customer_id": cust, "value": 25})
		require.False(t, isErr, out)
		assert.Contains(t, out, "accepted")
		out, _ = st.tool(t, 7, "ingest_event", map[string]any{"id": "m-1", "metric": "mcp_tokens", "customer_id": cust, "value": 25})
		assert.Contains(t, out, "idempotent", "retrying is safe")

		out, isErr = st.tool(t, 8, "ingestion_status", map[string]any{"hours": 1})
		require.False(t, isErr, out)
		assert.Contains(t, out, `"events"`)

		out, isErr = st.tool(t, 9, "set_budget", map[string]any{"customer_id": cust, "metric": "mcp_tokens", "limit": "100", "hard_cap": true})
		require.False(t, isErr, out)
		out, isErr = st.tool(t, 10, "check_decision", map[string]any{"customer_id": cust, "metric": "mcp_tokens", "quantity": "10"})
		require.False(t, isErr, out)
		assert.Contains(t, out, `"allow": true`)
	})

	t.Run("mistakes come back as tool errors the model can fix", func(t *testing.T) {
		out, isErr := st.tool(t, 11, "apply_manifest", map[string]any{"manifest": "apiVersion: abaxus/v9"})
		assert.True(t, isErr)
		assert.Contains(t, out, "apiVersion")

		out, isErr = st.tool(t, 12, "set_budget", map[string]any{"customer_id": "c", "metric": "m", "limit": "lots"})
		assert.True(t, isErr)
		assert.Contains(t, out, "limit")

		_, isErr = st.tool(t, 13, "ingest_event", map[string]any{"id": "x", "metric": "mcp_tokens", "customer_id": "c", "surprise": 1})
		assert.True(t, isErr, "unknown arguments are refused")
	})

	t.Run("protocol errors", func(t *testing.T) {
		m := st.rpc(t, 14, "no/such/method", nil)
		assert.Equal(t, float64(-32601), m["error"].(map[string]any)["code"])
		m = st.rpc(t, 15, "tools/call", map[string]any{"name": "nope"})
		assert.Equal(t, float64(-32602), m["error"].(map[string]any)["code"])
		code, _ := st.call(t, "GET", "/v1/mcp", "", "", nil)
		assert.Equal(t, http.StatusMethodNotAllowed, code)
	})

	_ = fmt.Sprint
}
