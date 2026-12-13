package data

import (
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

// registerMCPKline registers get_kline, get_indicator_catalog and calc_indicator.
// They are the operations behind the chart routes, so tool and route validate alike.
func (s *Handlers) registerMCPKline(r *mcp.Registry) {
	op.MCP(r, append([]op.Op{base.KlineToolOp(s.Data)}, base.IndicatorOps()...)...)
}
