package deploy

import (
	"context"

	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/deploy"
)

type mcpDeploymentIn struct {
	ID string `json:"id" validate:"required,max=64"`
}

func (s *Handlers) RegisterMCPDeployments(r *mcp.Registry) {
	s.RegisterMCPDeployControls(r)
	defer r.LabelDescriptions("[research]")
	op.MCP(r,
		common.Bind(s, op.Meta{Name: "list_deployments", Level: op.Read, Idempotent: true, Summary: "List the latest 50 managed paper deployments"},
			func(context.Context, struct{}) ([]deploy.Summary, error) {
				return deploy.Summaries(s.deployment.Runs.List()), nil
			}),
		common.Bind(s, op.Meta{Name: "get_deployment", Level: op.Read, Idempotent: true, Summary: "Read status for a managed paper deployment ID"},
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
