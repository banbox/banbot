package dashboard

import (
	"context"
	"errors"

	"github.com/banbox/banbot/web/live/calllog"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

type mcpCallsIn struct {
	op.PageIn
	Tool    string `json:"tool,omitempty" query:"tool" validate:"max=64"`
	Outcome string `json:"outcome,omitempty" query:"outcome" validate:"max=64" jsonschema:"ok, error (any failure) or an error code"`
	Key     string `json:"key,omitempty" query:"key" validate:"max=64" jsonschema:"API key id"`
	FromMS  int64  `json:"from_ms,omitempty" query:"from_ms" validate:"gte=0"`
	ToMS    int64  `json:"to_ms,omitempty" query:"to_ms" validate:"gte=0"`
}

func (in *mcpCallsIn) Validate() error { return common.LiveRange(in.FromMS, in.ToMS) }

type mcpCallsOut struct {
	// Enabled is false when the MCP endpoint or its call log is off.
	Enabled       bool            `json:"enabled"`
	RetentionDays int             `json:"retention_days"`
	Dropped       uint64          `json:"dropped"`
	Calls         []calllog.Entry `json:"calls"`
	NextCursor    string          `json:"next_cursor,omitempty"`
}

// MCPCallsOp reads the tool calls AI clients made on this account. It is a route for the account
// administrator only and deliberately not a tool: a client can neither read nor probe the log.
func (h *Dashboard) MCPCallsOp() op.Op {
	return common.AccountWriteOp(h.Core, "admin", op.Meta{Name: "list_mcp_calls", Path: "/mcp_calls", Level: op.Read, Idempotent: true, NoMCP: true,
		Paging:  &op.Paging{Max: liveDiagnosticPageLimit, Default: 50},
		Summary: "Read the tool calls AI clients made on the selected account, newest first (account administrators only)"},
		func(ctx context.Context, account string, in mcpCallsIn) (mcpCallsOut, error) {
			out := mcpCallsOut{Calls: []calllog.Entry{}}
			if !h.MCPCalls.Enabled() {
				return out, nil
			}
			calls, next, err := h.MCPCalls.List(ctx, calllog.Filter{Account: account, Tool: in.Tool, Outcome: in.Outcome, KeyID: in.Key,
				FromMS: in.FromMS, ToMS: in.ToMS, Cursor: in.Cursor, Limit: in.Limit})
			if errors.Is(err, calllog.ErrCursor) {
				return out, op.Invalid("cursor", err.Error())
			}
			if err != nil {
				return out, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "execution", Field: "calls", Reason: "call log unavailable"}
			}
			out.Enabled, out.RetentionDays, out.Dropped = true, h.MCPCalls.RetentionDays(), h.MCPCalls.Dropped()
			if len(calls) > 0 {
				out.Calls = calls
			}
			out.NextCursor = next
			return out, nil
		})
}
