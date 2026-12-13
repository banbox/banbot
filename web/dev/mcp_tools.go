package dev

import (
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

func (s *DevServer) MCPRegistry() *mcp.Registry {
	location := time.Local
	if s.Data != nil && s.Data.Clock != nil {
		location = s.Data.Clock.DisplayLocation()
	}
	r := mcp.NewRegistry(core.Version, location.String())
	r.SetServerName(mcp.ServerResearch)
	s.editor.RegisterMCPStrategy(r)
	s.backtest.RegisterMCPBacktest(r)
	s.research.RegisterMCPResearchTasks(r)
	s.tasks.RegisterMCPTaskCenter(r)
	op.MCP(r, s.btOps()...)
	s.data.RegisterMCPData(r)
	s.backtest.RegisterArtifactTools(r)
	registerMCPKnowledge(r)
	s.registerMCPResources(r)
	registerMCPStrategyResearch(r)
	s.research.RegisterResearchWorkflow(r)
	s.editor.RegisterMCPScript(r)
	s.registerMCPCoverage(r)
	r.LabelDescriptions("[research]")
	return r
}

// mcpPreflightIn is the editor YAML of a preflight.
