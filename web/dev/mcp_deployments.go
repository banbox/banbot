package dev

import (
	"context"
	"github.com/banbox/banbot/web/mcp/pairing"
	"net/http"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/deploy"
)

type mcpDeploymentIn struct {
	ID string `json:"id" validate:"required,max=64"`
}

func (s *DevServer) mcpHTTPHandler(level mcp.Level, password string) http.Handler {
	registry := s.MCPRegistry()
	if password == "" || !s.deployment.Ready() {
		return registry.LocalHTTPWithTokens(level, password, nil, s.connectService().TokenVerifier(pairing.AudienceResearch))
	}
	local := s.MCPRegistry()
	s.registerMCPDeployments(local)
	return registry.LocalHTTPWithTokens(level, password, local, s.connectService().TokenVerifier(pairing.AudienceResearch))
}

func (s *DevServer) registerMCPDeployments(r *mcp.Registry) {
	s.registerMCPDeployControls(r)
	defer r.LabelDescriptions("[research]")
	op.MCP(r,
		bind(s, op.Meta{Name: "list_deployments", Level: op.Read, Idempotent: true, Summary: "List the latest 50 managed paper deployments"},
			func(context.Context, struct{}) ([]deploy.Summary, error) {
				return deploy.Summaries(s.deployment.Runs.List()), nil
			}),
		bind(s, op.Meta{Name: "get_deployment", Level: op.Read, Idempotent: true, Summary: "Read status for a managed paper deployment ID"},
			func(_ context.Context, in mcpDeploymentIn) (deploy.Summary, error) {
				run, err := s.deployment.Runs.Get(in.ID)
				if err != nil {
					return deploy.Summary{}, deploymentNotFound()
				}
				return run.Summary(), nil
			}))
}

func deploymentNotFound() error {
	return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "id", Reason: "deployment was not found"}
}
