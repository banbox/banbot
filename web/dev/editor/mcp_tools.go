package editor

import (
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

func (s *Handlers) registerMCPStrategy(r *mcp.Registry) {
	op.MCP(r, s.strategyToolOps()...)
}
