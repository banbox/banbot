package dev

import (
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
	"net/http"
)

func (s *DevServer) mcpHTTPHandler(level mcp.Level, password string) http.Handler {
	registry := s.MCPRegistry()
	if password == "" || !s.deployment.Ready() {
		return registry.LocalHTTPWithTokens(level, password, nil, s.connectService().TokenVerifier(pairing.AudienceResearch))
	}
	local := s.MCPRegistry()
	s.registerMCPDeployments(local)
	return registry.LocalHTTPWithTokens(level, password, local, s.connectService().TokenVerifier(pairing.AudienceResearch))
}
