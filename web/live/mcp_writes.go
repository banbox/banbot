package live

import (
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

// registerMCPWrites registers the Agent's approval-filed writes and its reads of its own operations.
func (h *apiHandlers) registerMCPWrites(r *mcp.Registry) {
	h.registerKillSwitchTools(r)
	op.MCP(r, op.WithAccount(h.writeOps()...)...)
}
