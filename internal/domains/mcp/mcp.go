// Package mcp serves the Model Context Protocol over HTTP (JSON-RPC 2.0, the
// "Streamable HTTP" transport without streaming), so Claude, Cursor, ChatGPT
// and other MCP clients can set up and inspect a project in plain language.
//
// Tools call the same services as the REST API, with the caller's project, and
// the endpoint needs a secret key like the rest of /v1. Nothing here is
// reachable that a secret key could not already do over REST.
package mcp

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/gofiber/fiber/v2"
)

// ProtocolVersion is the MCP revision this server implements.
const ProtocolVersion = "2025-03-26"

// Instructions are shown to the model when it connects.
const Instructions = `ABAXUS is a usage-based billing engine. To set a project up:
1. export_manifest shows the current metrics and price plans as YAML.
2. Edit that YAML, then call apply_manifest with dry_run=true and read the plan.
3. Call apply_manifest with dry_run=false only when the user agrees.
To check that usage is arriving: ingestion_status. To control spend: set_budget, get_forecast and check_decision.
Amounts and quantities are decimal strings. Never invent customer ids.`

// Tool is one callable capability.
type Tool struct {
	Name        string
	Description string
	// Schema is the JSON Schema of the arguments.
	Schema map[string]any
	// Run executes the tool. A returned error is reported to the model as a
	// tool error it can correct, not as a protocol failure.
	Run func(ctx context.Context, args json.RawMessage) (any, error)
	// ReadOnly tools change nothing; clients may call them without asking.
	ReadOnly bool
}

// Server dispatches JSON-RPC requests to tools.
type Server struct {
	tools []Tool
	index map[string]Tool
	name  string
	ver   string
}

// NewServer builds a Server.
func NewServer(name, version string, tools []Tool) *Server {
	s := &Server{tools: tools, index: map[string]Tool{}, name: name, ver: version}
	for _, t := range tools {
		s.index[t.Name] = t
	}
	return s
}

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

// JSON-RPC error codes.
const (
	codeParse          = -32700
	codeInvalid        = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
)

// Handle serves POST /mcp.
func (s *Server) Handle(c *fiber.Ctx) error {
	var req request
	if err := json.Unmarshal(c.Body(), &req); err != nil {
		return c.JSON(response{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{codeParse, "not valid JSON"}})
	}
	if req.JSONRPC != "2.0" || req.Method == "" {
		return c.JSON(response{JSONRPC: "2.0", ID: nullID(req.ID), Error: &rpcError{codeInvalid, "not a JSON-RPC 2.0 request"}})
	}
	// A request without an id is a notification: no answer.
	if len(req.ID) == 0 {
		return c.SendStatus(fiber.StatusAccepted)
	}
	ctx := c.UserContext()
	if key := middleware.GetAPIKey(c); key != nil && key.KeyType == middleware.KeyTypeReadOnly {
		ctx = context.WithValue(ctx, readOnlyKey{}, true)
	}
	result, rerr := s.dispatch(ctx, req)
	resp := response{JSONRPC: "2.0", ID: req.ID, Result: result, Error: rerr}
	return c.JSON(resp)
}

type readOnlyKey struct{}

func isReadOnly(ctx context.Context) bool { v, _ := ctx.Value(readOnlyKey{}).(bool); return v }

func nullID(id json.RawMessage) json.RawMessage {
	if len(id) == 0 {
		return json.RawMessage("null")
	}
	return id
}

func (s *Server) dispatch(ctx context.Context, req request) (any, *rpcError) {
	switch req.Method {
	case "initialize":
		return map[string]any{
			"protocolVersion": ProtocolVersion,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": s.name, "version": s.ver},
			"instructions":    Instructions,
		}, nil
	case "ping":
		return map[string]any{}, nil
	case "tools/list":
		list := make([]map[string]any, 0, len(s.tools))
		for _, t := range s.tools {
			if isReadOnly(ctx) && !t.ReadOnly {
				continue // a read-only key does not even see tools that change things
			}
			list = append(list, map[string]any{
				"name": t.Name, "description": t.Description, "inputSchema": t.Schema,
				"annotations": map[string]any{"readOnlyHint": t.ReadOnly},
			})
		}
		return map[string]any{"tools": list}, nil
	case "tools/call":
		var p struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil || p.Name == "" {
			return nil, &rpcError{codeInvalidParams, "tools/call needs a tool name"}
		}
		tool, ok := s.index[p.Name]
		if !ok {
			return nil, &rpcError{codeInvalidParams, fmt.Sprintf("unknown tool %q", p.Name)}
		}
		if isReadOnly(ctx) && !tool.ReadOnly {
			return toolResult(fmt.Sprintf("%s changes data and this key is read-only. Use a secret key.", tool.Name), true), nil
		}
		if len(p.Arguments) == 0 {
			p.Arguments = json.RawMessage("{}")
		}
		out, err := tool.Run(ctx, p.Arguments)
		if err != nil {
			return toolResult(err.Error(), true), nil
		}
		b, _ := json.MarshalIndent(out, "", "  ")
		return toolResult(string(b), false), nil
	}
	return nil, &rpcError{codeMethodNotFound, "method not supported: " + req.Method}
}

func toolResult(text string, isError bool) map[string]any {
	return map[string]any{"content": []map[string]any{{"type": "text", "text": text}}, "isError": isError}
}
