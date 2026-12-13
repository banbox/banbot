package deploy

import (
	"context"

	"github.com/banbox/banbot/web/dev/common"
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
	switch {
	case !deploy.AccountName.MatchString(in.Account):
		return op.Invalid("account", "expected a paper account name")
	case in.Source != "strategy" && in.TaskID <= 0:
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
func (s *Handlers) deployReady() error {
	if !s.deployment.Ready() {
		return &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Reason: "paper deployment needs the local Web server started with a password"}
	}
	return nil
}

// DeployOps are the paper deployment operations under /api/dev/deploy; they sit behind guardDeploy.
// get_deploy_options and preview_deploy are also tools of the research MCP server (RegisterMCPDeployControls);
// the other operations are REST only (NoMCP): the MCP server has its own start/stop with confirm gates and
// a run view without logs (mcp_deployments.go).
func (s *Handlers) DeployOps() []op.Op {
	// m describes a route; ui marks the ones without an MCP tool, writes are POSTs.
	m := func(name, path, summary string, level op.Level, ui bool) op.Meta {
		meta := op.Meta{Name: name, Path: path, Summary: summary, Level: level, NoStore: true, NoMCP: ui, Idempotent: level == op.Read}
		if level != op.Read {
			meta.Method = "POST"
		}
		return meta
	}
	notFound := func() error {
		return &op.APIError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "id", Reason: "deployment was not found"}
	}
	return []op.Op{
		common.WsBind(s, m("get_deploy_options", "/deploy/options", "List strategies, paper accounts and the revision usable for a paper deployment. Use it before preview_deploy", op.Read, false),
			func(_ context.Context, s *Handlers, _ struct{}) (deploy.Options, error) {
				if err := s.deployReady(); err != nil {
					return deploy.Options{}, err
				}
				return s.deployment.ListOptions()
			}),
		common.WsBind(s, m("preview_deploy", "/deploy/preview", "Build and check a paper deployment configuration (redacted) without starting it. Live accounts are refused", op.Run, false),
			func(ctx context.Context, s *Handlers, in deployPreviewIn) (deploy.Preview, error) {
				if err := s.deployReady(); err != nil {
					return deploy.Preview{}, err
				}
				return s.deployment.Build(ctx, deploy.Request{Source: in.Source, Strategy: in.Strategy, Revision: in.Revision,
					TaskID: in.TaskID, Trial: in.Trial, Account: in.Account, Port: in.Port})
			}),
		common.WsBind(s, m("start_deploy_run", "/deploy/start", "Start a previewed paper deployment as a managed local process", op.Edit, true),
			func(ctx context.Context, s *Handlers, in deployIDIn) (deploy.Run, error) {
				return s.deployment.Start(ctx, in.ID)
			}),
		common.WsBind(s, m("list_deploy_runs", "/deploy/runs", "List the latest managed paper deployment runs", op.Read, true),
			func(context.Context, *Handlers, struct{}) (deployRunsOut, error) {
				return deployRunsOut{Items: append([]deploy.Run{}, s.deployment.Runs.List()...)}, nil
			}),
		common.WsBind(s, m("get_deploy_run", "/deploy/run", "Read one managed paper deployment run with its log tail", op.Read, true),
			func(_ context.Context, s *Handlers, in deployIDIn) (deploy.Run, error) {
				run, err := s.deployment.Runs.Get(in.ID)
				if err != nil {
					return deploy.Run{}, notFound()
				}
				return run, nil
			}),
		common.WsBind(s, m("stop_deploy_run", "/deploy/stop", "Stop a managed paper deployment run", op.Edit, true),
			func(_ context.Context, s *Handlers, in deployIDIn) (deploy.Run, error) {
				return s.deployment.Stop(in.ID)
			}),
		common.WsBind(s, m("preview_live_deploy", "/deploy/live-preview", "Review the configuration diff that moves a previewed paper deployment to a live account", op.Run, true),
			func(_ context.Context, s *Handlers, in deployLiveReviewIn) (deploy.LiveReview, error) {
				return s.deployment.ReviewLive(in.ID, in.Account, in.Env)
			}),
	}
}

// RegDeployAPI mounts the deploy operations behind the local-only guard.
func (s *Handlers) RegDeployAPI(api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Before: []fiber.Handler{s.guardDeploy}}, s.DeployOps()...)
}
