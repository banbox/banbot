package dev

import (
	"context"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/deploy"
	"github.com/gofiber/fiber/v2"
)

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
	if !deploy.AccountName.MatchString(in.Account) {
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

func (in *deployLiveReviewIn) Validate() error {
	if !deploy.AccountName.MatchString(in.Account) {
		return op.Invalid("account", "expected a live account name")
	}
	return nil
}

// deployReady fails unless local paper deployment is enabled (the dev server was started with a password).
func (s *DevServer) deployReady() error {
	if !s.deployment.Ready() {
		return &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Reason: "paper deployment needs the local Web server started with a password"}
	}
	return nil
}

// deployOps are the paper deployment operations under /api/dev/deploy; they sit behind guardDeploy.
// get_deploy_options and preview_deploy are also tools of the research MCP server (registerMCPDeployControls);
// the other operations are REST only (NoMCP): the MCP server has its own start/stop with confirm gates and
// a run view without logs (mcp_deployments.go).
func (s *DevServer) deployOps() []op.Op {
	return []op.Op{
		op.Operation[*DevServer, struct{}, deploy.Options]{
			Meta: op.Meta{Name: "get_deploy_options", Path: "/deploy/options", Level: op.Read, Idempotent: true, NoStore: true,
				Summary: "List strategies, paper accounts and the revision usable for a paper deployment. Use it before preview_deploy"},
			Handle: func(_ context.Context, s *DevServer, _ struct{}) (deploy.Options, error) {
				if err := s.deployReady(); err != nil {
					return deploy.Options{}, err
				}
				out, err := s.deployment.ListOptions()
				return out, workspaceError(err)
			},
		}.Bind(s),
		op.Operation[*DevServer, deployPreviewIn, deploy.Preview]{
			Meta: op.Meta{Name: "preview_deploy", Method: "POST", Path: "/deploy/preview", Level: op.Run, NoStore: true,
				Summary: "Build and check a paper deployment configuration (redacted) without starting it. Live accounts are refused"},
			Handle: func(ctx context.Context, s *DevServer, in deployPreviewIn) (deploy.Preview, error) {
				if err := s.deployReady(); err != nil {
					return deploy.Preview{}, err
				}
				out, err := s.deployment.Build(ctx, deploy.Request{Source: in.Source, Strategy: in.Strategy, Revision: in.Revision,
					TaskID: in.TaskID, Trial: in.Trial, Account: in.Account, Port: in.Port})
				return out, workspaceError(err)
			},
		}.Bind(s),
		op.Operation[*DevServer, deployIDIn, deploy.Run]{
			Meta: op.Meta{Name: "start_deploy_run", Method: "POST", Path: "/deploy/start", Level: op.Edit, NoStore: true, NoMCP: true,
				Summary: "Start a previewed paper deployment as a managed local process"},
			Handle: func(ctx context.Context, s *DevServer, in deployIDIn) (deploy.Run, error) {
				out, err := s.deployment.Start(ctx, in.ID)
				return out, workspaceError(err)
			},
		}.Bind(s),
		op.Operation[*DevServer, struct{}, deployRunsOut]{
			Meta: op.Meta{Name: "list_deploy_runs", Path: "/deploy/runs", Level: op.Read, Idempotent: true, NoStore: true, NoMCP: true,
				Summary: "List the latest managed paper deployment runs"},
			Handle: func(context.Context, *DevServer, struct{}) (deployRunsOut, error) {
				runs := s.deployment.Runs.List()
				if runs == nil {
					runs = []deploy.Run{}
				}
				return deployRunsOut{Items: runs}, nil
			},
		}.Bind(s),
		op.Operation[*DevServer, deployIDIn, deploy.Run]{
			Meta: op.Meta{Name: "get_deploy_run", Path: "/deploy/run", Level: op.Read, Idempotent: true, NoStore: true, NoMCP: true,
				Summary: "Read one managed paper deployment run with its log tail"},
			Handle: func(_ context.Context, s *DevServer, in deployIDIn) (deploy.Run, error) {
				run, err := s.deployment.Runs.Get(in.ID)
				if err != nil {
					return deploy.Run{}, &op.APIError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "id", Reason: "deployment was not found"}
				}
				return run, nil
			},
		}.Bind(s),
		op.Operation[*DevServer, deployIDIn, deploy.Run]{
			Meta: op.Meta{Name: "stop_deploy_run", Method: "POST", Path: "/deploy/stop", Level: op.Edit, NoStore: true, NoMCP: true,
				Summary: "Stop a managed paper deployment run"},
			Handle: func(_ context.Context, s *DevServer, in deployIDIn) (deploy.Run, error) {
				out, err := s.deployment.Stop(in.ID)
				return out, workspaceError(err)
			},
		}.Bind(s),
		op.Operation[*DevServer, deployLiveReviewIn, deploy.LiveReview]{
			Meta: op.Meta{Name: "preview_live_deploy", Method: "POST", Path: "/deploy/live-preview", Level: op.Run, NoStore: true, NoMCP: true,
				Summary: "Review the configuration diff that moves a previewed paper deployment to a live account"},
			Handle: func(_ context.Context, s *DevServer, in deployLiveReviewIn) (deploy.LiveReview, error) {
				out, err := s.deployment.ReviewLive(in.ID, in.Account, in.Env)
				return out, workspaceError(err)
			},
		}.Bind(s),
	}
}

// regDeployAPI mounts the deploy operations behind the local-only guard.
func (s *DevServer) regDeployAPI(api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Before: []fiber.Handler{s.guardDeploy}}, s.deployOps()...)
}
