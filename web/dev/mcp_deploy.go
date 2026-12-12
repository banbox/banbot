package dev

import (
	"context"
	"regexp"

	"github.com/banbox/banbot/web/mcp"
)

var mcpDeployID = regexp.MustCompile(`^[a-z0-9]{8,64}$`)

type mcpDeployPreviewArgs struct {
	Source   string `json:"source" jsonschema:"strategy, backtest or trial"`
	Strategy string `json:"strategy,omitempty" jsonschema:"For strategy: registered strategy name"`
	Revision string `json:"revision,omitempty" jsonschema:"For strategy: revision from get_deploy_options"`
	TaskID   int64  `json:"task_id,omitempty" jsonschema:"For backtest or trial: research task ID"`
	Trial    string `json:"trial,omitempty" jsonschema:"For trial: trial ID of the optimization task"`
	Account  string `json:"account" jsonschema:"A paper account from get_deploy_options"`
	Port     int    `json:"port" jsonschema:"Local port, 1024 to 65535"`
}

type mcpDeployControlArgs struct {
	ID      string `json:"id" jsonschema:"Preview ID for start_deploy, run ID for stop_deploy"`
	Confirm bool   `json:"confirm,omitempty" jsonschema:"False describes the action. Set true after the user approved"`
	Key     string `json:"idempotency_key"`
}

type mcpPackageStatusArgs struct {
	ID string `json:"id" jsonschema:"Package task ID shown by the Web UI"`
}

func (s *DevServer) mcpDeployReady() error {
	if !s.deployment.enabled || s.deployment.base == nil || s.deployment.inspect == nil {
		return &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Reason: "paper deployment needs the local Web server started with a password"}
	}
	return nil
}

// registerMCPDeployControls exposes the paper deployment workflow. It only
// previews and starts managed paper runs; live accounts are refused by the
// same preview service the Web UI uses.
func (s *DevServer) registerMCPDeployControls(r *mcp.Registry) {
	mcp.Register(r, "get_deploy_options", "List strategies, paper accounts and the revision usable for a paper deployment. Use it before preview_deploy", mcp.Read,
		func(ctx context.Context, _ struct{}, _ *mcp.Source) (any, error) {
			if err := s.mcpDeployReady(); err != nil {
				return nil, err
			}
			out, err := s.deployOptionsCore()
			if err != nil {
				return nil, fiberToolError(err)
			}
			return map[string]any{"data": out}, nil
		})
	mcp.Register(r, "preview_deploy", "Build and check a paper deployment configuration (redacted) without starting it. Use it to show the user what would run; live accounts are refused", mcp.Run,
		func(ctx context.Context, args mcpDeployPreviewArgs, _ *mcp.Source) (any, error) {
			if err := s.mcpDeployReady(); err != nil {
				return nil, err
			}
			if args.Source != "strategy" && args.Source != "backtest" && args.Source != "trial" {
				return nil, mcpError("validation", "source", "expected strategy, backtest or trial")
			}
			if args.Port < 1024 || args.Port > 65535 || !deployAccountName.MatchString(args.Account) {
				return nil, mcpError("validation", "account", "expected a paper account name and a port from 1024 to 65535")
			}
			if (args.Source != "strategy" && args.TaskID <= 0) || len(args.Strategy) > 128 || len(args.Revision) > 128 ||
				(args.Source == "trial" && !optimizeTrialID.MatchString(args.Trial)) {
				return nil, mcpError("validation", "task_id", "provide the strategy, or a task_id (and trial for source=trial)")
			}
			out, err := s.previewDeployCore(ctx, deployRequest{
				Source: args.Source, Strategy: args.Strategy, Revision: args.Revision, TaskID: args.TaskID,
				Trial: args.Trial, Account: args.Account, Port: args.Port})
			if err != nil {
				return nil, fiberToolError(err)
			}
			return map[string]any{"data": out}, nil
		})
	mcp.Register(r, "start_deploy", "Start a previewed paper deployment as a managed local process. Needs the preview ID and, after the user approved, confirm=true", mcp.Edit,
		func(ctx context.Context, args mcpDeployControlArgs, _ *mcp.Source) (any, error) {
			if err := s.mcpDeployReady(); err != nil {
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
				if err != nil {
					return nil, fiberToolError(err)
				}
				return map[string]any{"data": out}, nil
			})
		})
	mcp.Register(r, "stop_deploy", "Stop a managed paper deployment run. Needs confirm=true after the user approved", mcp.Edit,
		func(ctx context.Context, args mcpDeployControlArgs, _ *mcp.Source) (any, error) {
			if err := s.mcpDeployReady(); err != nil {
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
				if err != nil {
					return nil, fiberToolError(err)
				}
				return map[string]any{"data": out}, nil
			})
		})
}

// registerMCPPackageStatus reports a server package build started in the Web
// UI. Creating a package is not exposed: the response carries the one-time
// access key of the new server, which must never reach a model.
func (s *DevServer) registerMCPPackageStatus(r *mcp.Registry) {
	mcp.Register(r, "get_deploy_package_status", "Read the build state of a server deployment package started in the Web UI. The package and its access key are downloaded in the browser only", mcp.Read,
		func(ctx context.Context, args mcpPackageStatusArgs, _ *mcp.Source) (any, error) {
			if !packageIDPattern.MatchString(args.ID) {
				return nil, mcpError("validation", "id", "expected a package task ID")
			}
			status, err := s.getDeployPackageStatusCore(args.ID)
			if err != nil {
				return nil, fiberToolError(err)
			}
			status.DownloadURL = ""
			return map[string]any{"data": status}, nil
		})
}
