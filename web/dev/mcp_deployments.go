package dev

import (
	"context"
	"net/http"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/deploy"
)

// mcpDeploymentStatus is the run view an agent gets: no log tail, journal or failure text.
type mcpDeploymentStatus struct {
	ID       string `json:"id"`
	Account  string `json:"account"`
	Status   string `json:"status"`
	ExitCode *int   `json:"exit_code,omitempty"`
}

func mcpDeploymentView(run deploy.Run) mcpDeploymentStatus {
	return mcpDeploymentStatus{ID: run.ID, Account: run.Account, Status: run.Status, ExitCode: run.ExitCode}
}

type mcpDeploymentIn struct {
	ID string `json:"id" validate:"required,max=64"`
}

func (s *DevServer) mcpHTTPHandler(level mcp.Level, password string) http.Handler {
	registry := s.MCPRegistry()
	if password == "" || !s.deployment.Ready() {
		return registry.LocalHTTPWithTokens(level, password, nil, s.mcpTokenVerifier())
	}
	local := s.MCPRegistry()
	s.registerMCPDeployments(local)
	return registry.LocalHTTPWithTokens(level, password, local, s.mcpTokenVerifier())
}

func (s *DevServer) registerMCPDeployments(r *mcp.Registry) {
	s.registerMCPDeployControls(r)
	defer r.LabelDescriptions("[research]")
	op.MCP(r,
		op.Operation[*DevServer, struct{}, []mcpDeploymentStatus]{
			Meta: op.Meta{Name: "list_deployments", Level: op.Read, Idempotent: true,
				Summary: "List the latest 50 managed paper deployments"},
			Handle: func(_ context.Context, s *DevServer, _ struct{}) ([]mcpDeploymentStatus, error) {
				runs := s.deployment.Runs.List()
				statuses := make([]mcpDeploymentStatus, 0, len(runs))
				for _, run := range runs {
					statuses = append(statuses, mcpDeploymentView(run))
				}
				return statuses, nil
			},
		}.Bind(s),
		op.Operation[*DevServer, mcpDeploymentIn, mcpDeploymentStatus]{
			Meta: op.Meta{Name: "get_deployment", Level: op.Read, Idempotent: true,
				Summary: "Read status for a managed paper deployment ID"},
			Handle: func(_ context.Context, s *DevServer, in mcpDeploymentIn) (mcpDeploymentStatus, error) {
				run, err := s.deployment.Runs.Get(in.ID)
				if err != nil {
					return mcpDeploymentStatus{}, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "id", Reason: "deployment was not found"}
				}
				return mcpDeploymentView(run), nil
			},
		}.Bind(s))
}
