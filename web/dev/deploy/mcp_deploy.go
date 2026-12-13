package deploy

import (
	"context"

	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

type mcpDeployControlArgs struct {
	ID      string `json:"id" validate:"required,min=8,max=64,lowercase,alphanum" jsonschema:"Preview ID for start_deploy, run ID for stop_deploy"`
	Confirm bool   `json:"confirm,omitempty" jsonschema:"False describes the action. Set true after the user approved"`
	Key     string `json:"idempotency_key" validate:"required,max=128"`
}

// RegisterMCPDeployControls exposes the paper deployment workflow. It only previews and starts managed paper
// runs; live accounts are refused by the same preview service the Web UI uses. Options and preview are the
// REST operations of DeployOps (the others are NoMCP); start and stop add the confirm gate and idempotency
// journal an agent needs.
func (s *Handlers) RegisterMCPDeployControls(r *mcp.Registry) {
	op.MCP(r, s.DeployOps()...)
	op.MCP(r,
		common.Bind(s, op.Meta{Name: "start_deploy", Level: op.Edit,
			Summary: "Start a previewed paper deployment as a managed local process. Needs the preview ID and, after the user approved, confirm=true"},
			func(ctx context.Context, args mcpDeployControlArgs) (any, error) {
				if err := s.deployReady(); err != nil {
					return nil, err
				}
				preview, pending := s.deployment.Pending(args.ID)
				if !pending {
					if _, err := s.deployment.Runs.Get(args.ID); err != nil {
						return nil, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "conflict", Field: "id", Reason: "preview expired or unknown; run preview_deploy again"}
					}
				} else if summary, ask := common.McpNeedConfirm(args.Confirm, map[string]any{"action": "start_deploy", "preview": preview}); ask {
					return summary, nil
				}
				keyed := args
				keyed.Confirm = false
				return s.McpWrites.Do("start_deploy", args.Key, keyed, func() (any, error) {
					out, err := s.deployment.Start(ctx, args.ID)
					return out, common.WorkspaceError(err)
				})
			}),
		common.Bind(s, op.Meta{Name: "stop_deploy", Level: op.Edit,
			Summary: "Stop a managed paper deployment run. Needs confirm=true after the user approved"},
			func(_ context.Context, args mcpDeployControlArgs) (any, error) {
				if err := s.deployReady(); err != nil {
					return nil, err
				}
				run, err := s.deployment.Runs.Get(args.ID)
				if err != nil {
					return nil, deploymentNotFound()
				}
				if pending, ask := common.McpNeedConfirm(args.Confirm, map[string]any{"action": "stop_deploy", "run": run.Summary()}); ask {
					return pending, nil
				}
				keyed := args
				keyed.Confirm = false
				return s.McpWrites.Do("stop_deploy", args.Key, keyed, func() (any, error) {
					out, err := s.deployment.Stop(args.ID)
					return out, common.WorkspaceError(err)
				})
			}))
}
