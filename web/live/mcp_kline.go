package live

import (
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

// registerMCPKline registers get_kline: the chart's history operation bounded to 1500 bars,
// for an authenticated account.
func (h *apiHandlers) registerMCPKline(r *mcp.Registry) {
	op.MCP(r, op.WithAccount(base.KlineToolOp(h.deps.DataDeps()))...)
}
