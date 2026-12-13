package dev

import (
	"github.com/banbox/banbot/web/mcp"
)

// registerMCPCoverage adds the tools that bring the MCP surface level with the
// research Web UI. Every tool reuses the service or handler behind the UI.
func (s *DevServer) registerMCPCoverage(r *mcp.Registry) {
	s.data.RegisterMCPKline(r)
	s.data.RegisterMCPDataMaintenance(r)
	s.backtest.RegisterMCPBacktestManagement(r)
	s.deploy.RegisterMCPSetup(r)
	s.research.RegisterMCPFactor(r)
	s.deploy.RegisterMCPPackageStatus(r)
}
