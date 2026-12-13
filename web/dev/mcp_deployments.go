package dev

import (
	"net/http"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/pairing"
)

func (s *DevServer) mcpHTTPHandler(level mcp.Level, password string) http.Handler {
	registry := s.MCPRegistry()
	if password == "" || !s.deploy.ManagedReady() {
		return registry.LocalHTTPWithTokens(level, password, nil, s.deploy.ConnectService().TokenVerifier(pairing.AudienceResearch))
	}
	local := s.MCPRegistry()
	s.deploy.RegisterMCPDeployments(local)
	return registry.LocalHTTPWithTokens(level, password, local, s.deploy.ConnectService().TokenVerifier(pairing.AudienceResearch))
}
