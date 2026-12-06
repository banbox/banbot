package live

import "github.com/banbox/banbot/web/mcp"

// registerMCPCoverage adds the tools that bring the live MCP surface level
// with the dashboard. Reads reuse the handlers behind the dashboard routes.
// Trading writes (closing exchange positions, applying config edits) are not
// registered here: they must go through the approval flow in mcpWrite.
func (h *apiHandlers) registerMCPCoverage(r *mcp.Registry) {
	h.registerMCPEquity(r)
	h.registerMCPIncomes(r)
	h.registerMCPPositions(r)
	h.registerMCPSettings(r)
	h.registerMCPKline(r)
}
