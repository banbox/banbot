package editor

import (
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

func (s *Handlers) RegisterMCPStrategy(r *mcp.Registry) {
	op.MCP(r, s.strategyToolOps()...)
}
