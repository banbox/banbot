package dev

import (
	"context"
	"regexp"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

var mcpDeployID = regexp.MustCompile(`^[a-z0-9]{8,64}$`)

type mcpDeployControlArgs struct {
	ID      string `json:"id" validate:"required" jsonschema:"Preview ID for start_deploy, run ID for stop_deploy"`
	Confirm bool   `json:"confirm,omitempty" jsonschema:"False describes the action. Set true after the user approved"`
	Key     string `json:"idempotency_key" validate:"required"`
}

type mcpPackageStatusArgs struct {
	ID string `json:"id" validate:"required" jsonschema:"Package task ID shown by the Web UI"`
}

func (s *DevServer) mcpDeployReady() error { return s.deployReady() }

// registerMCPDeployControls exposes the paper deployment workflow. It only
// previews and starts managed paper runs; live accounts are refused by the
// same preview service the Web UI uses. Options and preview are the REST operations;
// start and stop add the confirm gate and idempotency journal an agent needs.
func (s *DevServer) registerMCPDeployControls(r *mcp.Registry) {
	op.MCP(r, s.deployOps()[:2]...)
	op.MCP(r,
		op.Operation[*DevServer, mcpDeployControlArgs, any]{
			Meta: op.Meta{Name: "start_deploy", Level: op.Edit,
				Summary: "Start a previewed paper deployment as a managed local process. Needs the preview ID and, after the user approved, confirm=true"},
			Handle: func(ctx context.Context, s *DevServer, args mcpDeployControlArgs) (any, error) {
				if err := s.deployReady(); err != nil {
					return nil, err
				}
				if !mcpDeployID.MatchString(args.ID) {
					return nil, mcpError("validation", "id", "expected a preview ID from preview_deploy")
				}
				draft := s.deployment.draft(args.ID)
				if draft == nil {
					if _, err := s.deployment.runs.get(args.ID); err != nil {
						return nil, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "conflict", Field: "id", Reason: "preview expired or unknown; run preview_deploy again"}
					}
				} else if pending, ask := mcpNeedConfirm(args.Confirm, map[string]any{"action": "start_deploy", "preview": draft.deployPreview}); ask {
					return pending, nil
				}
				keyed := args
				keyed.Confirm = false
				return s.mcpWrites.do("start_deploy", args.Key, keyed, func() (any, error) {
					out, err := s.startDeployCore(ctx, deployIDBody{ID: args.ID})
					return out, fiberToolError(err)
				})
			},
		}.Bind(s),
		op.Operation[*DevServer, mcpDeployControlArgs, any]{
			Meta: op.Meta{Name: "stop_deploy", Level: op.Edit,
				Summary: "Stop a managed paper deployment run. Needs confirm=true after the user approved"},
			Handle: func(_ context.Context, s *DevServer, args mcpDeployControlArgs) (any, error) {
				if err := s.deployReady(); err != nil {
					return nil, err
				}
				if !mcpDeployID.MatchString(args.ID) {
					return nil, mcpError("validation", "id", "expected a deployment run ID")
				}
				run, err := s.deployment.runs.get(args.ID)
				if err != nil {
					return nil, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "id", Reason: "deployment was not found"}
				}
				if pending, ask := mcpNeedConfirm(args.Confirm, map[string]any{"action": "stop_deploy", "run": mcpDeploymentView(run)}); ask {
					return pending, nil
				}
				keyed := args
				keyed.Confirm = false
				return s.mcpWrites.do("stop_deploy", args.Key, keyed, func() (any, error) {
					out, err := s.stopDeployCore(deployIDBody{ID: args.ID})
					return out, fiberToolError(err)
				})
			},
		}.Bind(s))
}

// registerMCPPackageStatus reports a server package build started in the Web
// UI. Creating a package is not exposed: the response carries the one-time
// access key of the new server, which must never reach a model.
func (s *DevServer) registerMCPPackageStatus(r *mcp.Registry) {
	op.MCP(r, op.Operation[*DevServer, mcpPackageStatusArgs, packageStatus]{
		Meta: op.Meta{Name: "get_deploy_package_status", Level: op.Read, Idempotent: true,
			Summary: "Read the build state of a server deployment package started in the Web UI. The package and its access key are downloaded in the browser only"},
		Handle: func(_ context.Context, s *DevServer, in mcpPackageStatusArgs) (packageStatus, error) {
			if !packageIDPattern.MatchString(in.ID) {
				return packageStatus{}, mcpError("validation", "id", "expected a package task ID")
			}
			status, err := s.getDeployPackageStatusCore(in.ID)
			if err != nil {
				return packageStatus{}, fiberToolError(err)
			}
			status.DownloadURL = ""
			return status, nil
		},
	}.Bind(s))
}
