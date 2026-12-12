package dev

import (
	"context"
	"github.com/banbox/banbot/web/workspace/deploy"
	"net/http"

	"github.com/banbox/banbot/web/mcp"
)

type mcpDeploymentStatus struct {
	ID       string `json:"id"`
	Account  string `json:"account"`
	Status   string `json:"status"`
	ExitCode *int   `json:"exit_code,omitempty"`
}

func (s *DevServer) mcpHTTPHandler(level mcp.Level, password string) http.Handler {
	registry := s.MCPRegistry()
	if password == "" || !s.deployment.enabled || s.deployment.base == nil || s.deployment.inspect == nil {
		return registry.LocalHTTPWithTokens(level, password, nil, s.mcpTokenVerifier())
	}
	local := s.MCPRegistry()
	s.registerMCPDeployments(local)
	return registry.LocalHTTPWithTokens(level, password, local, s.mcpTokenVerifier())
}

func (s *DevServer) registerMCPDeployments(r *mcp.Registry) {
	s.registerMCPDeployControls(r)
	defer r.LabelDescriptions("[research]")
	mcp.Register(r, "list_deployments", "List the latest 50 managed paper deployments", mcp.Read,
		func(_ context.Context, _ struct{}, _ *mcp.Source) (any, error) {
			runs := s.deployment.runs.List()
			statuses := make([]mcpDeploymentStatus, 0, len(runs))
			for _, run := range runs {
				statuses = append(statuses, mcpDeploymentView(run))
			}
			return statuses, nil
		})
	mcp.Register(r, "get_deployment", "Read status for a managed paper deployment ID", mcp.Read,
		func(_ context.Context, args struct {
			ID string `json:"id"`
		}, _ *mcp.Source) (any, error) {
			run, err := s.deployment.runs.Get(args.ID)
			if err != nil {
				return nil, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "id", Reason: "deployment was not found"}
			}
			return mcpDeploymentView(run), nil
		})
}

func mcpDeploymentView(run deploy.Run) mcpDeploymentStatus {
	return mcpDeploymentStatus{ID: run.ID, Account: run.Account, Status: run.Status, ExitCode: run.ExitCode}
}
