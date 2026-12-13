package gwlink

import (
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

// registerMCPWrites registers the Agent's approval-filed writes and its reads of its own operations.
func (h *Link) registerMCPWrites(r *mcp.Registry) {
	h.RegisterKillSwitchTools(r)
	op.MCP(r, op.WithAccount(h.WriteOps()...)...)
}
