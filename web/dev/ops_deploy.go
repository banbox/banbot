package dev

import (
	"context"
	"github.com/banbox/banbot/web/workspace/deploy"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

type deployOptionsOut struct {
	Strategies    []string `json:"strategies"`
	Revision      string   `json:"revision"`
	PaperAccounts []string `json:"paper_accounts"`
	LiveAccounts  []string `json:"live_accounts"`
}

// deployPreviewIn describes the paper deployment to build and check.
type deployPreviewIn struct {
	Source   string `json:"source" validate:"required,oneof=strategy backtest trial" jsonschema:"strategy, backtest or trial"`
	Strategy string `json:"strategy,omitempty" validate:"max=128" jsonschema:"For strategy: registered strategy name"`
	Revision string `json:"revision,omitempty" validate:"max=128" jsonschema:"For strategy: revision from get_deploy_options"`
	TaskID   int64  `json:"task_id,omitempty" validate:"gte=0" jsonschema:"For backtest or trial: research task ID"`
	Trial    string `json:"trial,omitempty" jsonschema:"For trial: trial ID of the optimization task"`
	Account  string `json:"account" validate:"required" jsonschema:"A paper account from get_deploy_options"`
	Port     int    `json:"port" validate:"gte=1024,lte=65535" jsonschema:"Local port, 1024 to 65535"`
}

func (in *deployPreviewIn) Validate() error {
	if !deployAccountName.MatchString(in.Account) {
		return op.Invalid("account", "expected a paper account name")
	}
	if in.Source != "strategy" && in.TaskID <= 0 {
		return op.Invalid("task_id", "provide the strategy, or a task_id (and trial for source=trial)")
	}
	return nil
}

type deployIDIn struct {
	ID string `json:"id" query:"id" validate:"required" jsonschema:"Preview ID for start, run ID for stop and get"`
}

type deployRunsOut struct {
	Items []deploy.Run `json:"items"`
}

type deployLiveReviewIn struct {
	ID      string `json:"id" validate:"required" jsonschema:"Paper preview ID"`
	Account string `json:"account" validate:"required"`
	Env     string `json:"env" validate:"required,oneof=prod test"`
}

type deployLiveReviewOut struct {
	Diff   string        `json:"diff"`
	Checks []DeployCheck `json:"checks"`
}

// deployReady fails unless local paper deployment is enabled (the dev server was started with a password).
func (s *DevServer) deployReady() error {
	if !s.deployment.enabled || s.deployment.base == nil || s.deployment.inspect == nil {
		return &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Reason: "paper deployment needs the local Web server started with a password"}
	}
	return nil
}

// deployOps are the paper deployment operations under /api/dev/deploy; they sit behind guardDeploy.
// get_deploy_options and preview_deploy are also tools of the research MCP server (see registerMCPDeployControls).
func (s *DevServer) deployOps() []op.Op {
	return []op.Op{
		op.Operation[*DevServer, struct{}, deployOptionsOut]{
			Meta: op.Meta{Name: "get_deploy_options", Path: "/deploy/options", Level: op.Read, Idempotent: true, NoStore: true,
				Summary: "List strategies, paper accounts and the revision usable for a paper deployment. Use it before preview_deploy"},
			Handle: func(_ context.Context, s *DevServer, _ struct{}) (deployOptionsOut, error) {
				if err := s.deployReady(); err != nil {
					return deployOptionsOut{}, err
				}
				out, err := s.deployOptionsCore()
				return out, fiberToolError(err)
			},
		}.Bind(s),
		op.Operation[*DevServer, deployPreviewIn, deployPreview]{
			Meta: op.Meta{Name: "preview_deploy", Method: "POST", Path: "/deploy/preview", Level: op.Run, NoStore: true,
				Summary: "Build and check a paper deployment configuration (redacted) without starting it. Live accounts are refused"},
			Handle: func(ctx context.Context, s *DevServer, in deployPreviewIn) (deployPreview, error) {
				if err := s.deployReady(); err != nil {
					return deployPreview{}, err
				}
				out, err := s.previewDeployCore(ctx, deployRequest{Source: in.Source, Strategy: in.Strategy, Revision: in.Revision,
					TaskID: in.TaskID, Trial: in.Trial, Account: in.Account, Port: in.Port})
				return out, fiberToolError(err)
			},
		}.Bind(s),
		op.Operation[*DevServer, deployIDIn, deploy.Run]{
			Meta: op.Meta{Name: "start_deploy_run", Method: "POST", Path: "/deploy/start", Level: op.Edit, NoStore: true,
				Summary: "Start a previewed paper deployment as a managed local process"},
			Handle: func(ctx context.Context, s *DevServer, in deployIDIn) (deploy.Run, error) {
				out, err := s.startDeployCore(ctx, deployIDBody{ID: in.ID})
				return out, fiberToolError(err)
			},
		}.Bind(s),
		op.Operation[*DevServer, struct{}, deployRunsOut]{
			Meta: op.Meta{Name: "list_deploy_runs", Path: "/deploy/runs", Level: op.Read, Idempotent: true, NoStore: true,
				Summary: "List the latest managed paper deployment runs"},
			Handle: func(context.Context, *DevServer, struct{}) (deployRunsOut, error) {
				runs := s.deployment.runs.List()
				if runs == nil {
					runs = []deploy.Run{}
				}
				return deployRunsOut{Items: runs}, nil
			},
		}.Bind(s),
		op.Operation[*DevServer, deployIDIn, deploy.Run]{
			Meta: op.Meta{Name: "get_deploy_run", Path: "/deploy/run", Level: op.Read, Idempotent: true, NoStore: true,
				Summary: "Read one managed paper deployment run with its log tail"},
			Handle: func(_ context.Context, s *DevServer, in deployIDIn) (deploy.Run, error) {
				run, err := s.deployment.runs.Get(in.ID)
				if err != nil {
					return deploy.Run{}, &op.APIError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "id", Reason: "deployment was not found"}
				}
				return run, nil
			},
		}.Bind(s),
		op.Operation[*DevServer, deployIDIn, deploy.Run]{
			Meta: op.Meta{Name: "stop_deploy_run", Method: "POST", Path: "/deploy/stop", Level: op.Edit, NoStore: true,
				Summary: "Stop a managed paper deployment run"},
			Handle: func(_ context.Context, s *DevServer, in deployIDIn) (deploy.Run, error) {
				out, err := s.stopDeployCore(deployIDBody{ID: in.ID})
				return out, fiberToolError(err)
			},
		}.Bind(s),
		op.Operation[*DevServer, deployLiveReviewIn, deployLiveReviewOut]{
			Meta: op.Meta{Name: "preview_live_deploy", Method: "POST", Path: "/deploy/live-preview", Level: op.Run, NoStore: true,
				Summary: "Review the configuration diff that moves a previewed paper deployment to a live account"},
			Handle: func(_ context.Context, s *DevServer, in deployLiveReviewIn) (deployLiveReviewOut, error) {
				out, err := s.previewLiveDeployCore(in)
				return out, fiberToolError(err)
			},
		}.Bind(s),
	}
}

// regDeployAPI mounts the deploy operations behind the local-only guard.
func (s *DevServer) regDeployAPI(api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Before: []fiber.Handler{s.guardDeploy}}, s.deployOps()...)
}
