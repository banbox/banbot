package dev

import (
	"github.com/banbox/banbot/web/mcp"
)

// registerMCPCoverage adds the tools that bring the MCP surface level with the
// research Web UI. Every tool reuses the service or handler behind the UI.
func (s *DevServer) registerMCPCoverage(r *mcp.Registry) {
	s.registerMCPKline(r)
	s.registerMCPDataMaintenance(r)
	s.registerMCPBacktestManagement(r)
	s.registerMCPSetup(r)
	s.registerMCPFactor(r)
	s.registerMCPPackageStatus(r)
}
