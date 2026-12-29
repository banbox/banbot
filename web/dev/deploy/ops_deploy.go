package deploy

import (
	"context"
	"fmt"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/workspace/devapi"
	"maps"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/confirm"
	"github.com/banbox/banbot/web/workspace/deploy"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/gofiber/fiber/v2"
)

// DeployOps are the paper deployment operations under /api/dev/deploy; they sit behind Paper.Guard.
// get_deploy_options and preview_deploy are also tools of the research MCP server (RegisterMCPDeployControls);
// the other operations are REST only (NoMCP): the MCP server has its own start/stop with confirm gates and
// a run view without logs (mcp_deployments.go).
func (s *Handlers) DeployOps() []op.Op {
	return []op.Op{
		devapi.WsBind(s, routeMeta("get_deploy_options", "/deploy/options", "List strategies, paper accounts and the revision usable for a paper deployment. Use it before preview_deploy", op.Read, false),
			func(_ context.Context, s *Handlers, _ struct{}) (deploy.Options, error) {
				if err := s.deployment.Require(); err != nil {
					return deploy.Options{}, err
				}
				return s.deployment.ListOptions()
			}),
		devapi.WsBind(s, routeMeta("preview_deploy", "/deploy/preview", "Build and check a paper deployment configuration (redacted) without starting it. Live accounts are refused", op.Run, false),
			func(ctx context.Context, s *Handlers, in deploy.PreviewIn) (deploy.Preview, error) {
				if err := s.deployment.Require(); err != nil {
					return deploy.Preview{}, err
				}
				return s.deployment.Build(ctx, deploy.Request(in))
			}),
		devapi.WsBind(s, routeMeta("start_deploy_run", "/deploy/start", "Start a previewed paper deployment as a managed local process", op.Edit, true),
			func(ctx context.Context, s *Handlers, in deploy.IDIn) (deploy.Run, error) {
				return s.deployment.Start(ctx, in.ID)
			}),
		devapi.WsBind(s, routeMeta("list_deploy_runs", "/deploy/runs", "List the latest managed paper deployment runs", op.Read, true),
			func(context.Context, *Handlers, struct{}) (deploy.RunsOut, error) {
				return deploy.RunsOut{Items: append([]deploy.Run{}, s.deployment.Runs.List()...)}, nil
			}),
		devapi.WsBind(s, routeMeta("get_deploy_run", "/deploy/run", "Read one managed paper deployment run with its log tail", op.Read, true),
			func(_ context.Context, s *Handlers, in deploy.IDIn) (deploy.Run, error) {
				return s.deployment.Run(in.ID)
			}),
		devapi.WsBind(s, routeMeta("stop_deploy_run", "/deploy/stop", "Stop a managed paper deployment run", op.Edit, true),
			func(_ context.Context, s *Handlers, in deploy.IDIn) (deploy.Run, error) {
				return s.deployment.Stop(in.ID)
			}),
		devapi.WsBind(s, routeMeta("preview_live_deploy", "/deploy/live-preview", "Review the configuration diff that moves a previewed paper deployment to a live account", op.Run, true),
			func(_ context.Context, s *Handlers, in deploy.LiveReviewIn) (deploy.LiveReview, error) {
				return s.deployment.ReviewLive(in.ID, in.Account, in.Accounts, in.Env)
			}),
	}
}

// RegDeployAPI mounts the deploy operations behind the local-only guard.
func (s *Handlers) RegDeployAPI(api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal, Before: []fiber.Handler{s.deployment.Guard}}, s.DeployOps()...)
}

// deployResearchInput loads the research configuration of a completed backtest or a successful optimization
// trial; deploy.Paper calls it for the non-strategy sources.
func (s *Handlers) deployResearchInput(ctx context.Context, request deploy.Request) (*config.Config, error) {
	var raw string
	switch request.Source {
	case "backtest":
		q, conn, err := s.Conn()
		if err != nil {
			return nil, err
		}
		task, readErr := backtest.GetBacktestTask(ctx, q, request.TaskID)
		conn.Close()
		if readErr != nil || task.Status != ormu.BtStatusDone {
			return nil, fmt.Errorf("backtest is unavailable")
		}
		if noData := report.NoDataOf(task); noData != nil {
			return nil, fmt.Errorf("backtest processed no candle and has no result: %s", noData.Message)
		}
		if raw, readErr = s.bt.BacktestSnapshot(task); readErr != nil {
			return nil, readErr
		}
	case "trial":
		if !common.OptimizeTrialValid(request.Trial) {
			return nil, fmt.Errorf("invalid trial id")
		}
		task, err := s.research.GetOptimizeTask(ctx, request.TaskID)
		if err != nil {
			return nil, err
		}
		results, err := s.research.OptimizeTrials(ctx, task.ID, true)
		if err != nil {
			return nil, err
		}
		input, err := s.research.OptimizeSnapshot(task)
		if err != nil {
			return nil, err
		}
		if raw, err = deploy.TrialSnapshot(input, results.Trials, request.Trial); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("invalid research source")
	}
	return deploy.SnapshotConfig(raw, s.DataDir())
}

// controlOp is a start or stop tool of a managed run: ask describes the action for the user to approve (nil:
// nothing to approve), the journal makes the confirmed call idempotent.
func (s *Handlers) controlOp(name, summary string, ask func(id string) (map[string]any, error), do func(context.Context, string) (deploy.Run, error)) op.Op {
	return devapi.Bind(s, op.Meta{Name: name, Level: op.Edit, Summary: summary},
		func(ctx context.Context, args deploy.ControlIn) (any, error) {
			if err := s.deployment.Require(); err != nil {
				return nil, err
			}
			keyed := args
			keyed.Confirm, keyed.ConfirmID = false, ""
			var action map[string]any
			call := confirm.Call{Tool: name, Args: keyed, Confirm: args.Confirm, ID: args.ConfirmID,
				Describe: func() (map[string]any, any, error) {
					var err error
					action, err = ask(args.ID)
					// A preview stays readable after its run started, so the run is part of the state.
					_, noRun := s.deployment.Run(args.ID)
					return action, []any{action, noRun == nil}, err
				}}
			pending, err := ask(args.ID)
			if err != nil {
				return nil, err
			}
			// A run that already started has nothing to approve, but confirm=true is still refused.
			if pending != nil || args.Confirm {
				prompt, err := s.McpWrites.Confirms.Ask(ctx, call)
				if err != nil {
					return nil, err
				}
				if prompt != nil {
					out := maps.Clone(action)
					return prompt.Fields(out), nil
				}
			}
			return s.McpWrites.Do(name, args.Key, keyed, func() (any, error) {
				// An approval given for a run that changed meanwhile must not run.
				if pending != nil || args.ConfirmID != "" {
					if err := s.McpWrites.Confirms.Run(ctx, call); err != nil {
						return nil, err
					}
				}
				out, err := do(ctx, args.ID)
				return out, devapi.WorkspaceError(err)
			})
		})
}

// RegisterMCPDeployControls exposes the paper deployment workflow. It only previews and starts managed paper
// runs; live accounts are refused by the same preview service the Web UI uses. Options and preview are the
// REST operations of DeployOps (the others are NoMCP); start and stop add the confirm gate and idempotency
// journal an agent needs.
func (s *Handlers) RegisterMCPDeployControls(r *mcp.Registry) {
	op.MCP(r, s.DeployOps()...)
	op.MCP(r,
		s.controlOp("start_deploy", "Start a previewed paper deployment as a managed local process. Needs the preview ID; the first call returns a confirmation the user approves in the Web UI (confirm_url), then repeat the identical call with confirm_id",
			s.deployment.ConfirmStart, s.deployment.Start),
		s.controlOp("stop_deploy", "Stop a managed paper deployment run. The first call returns a confirmation the user approves in the Web UI (confirm_url), then repeat the identical call with confirm_id",
			s.deployment.ConfirmStop, func(_ context.Context, id string) (deploy.Run, error) { return s.deployment.Stop(id) }))
}

// RegisterMCPDeployments exposes the deployment controls and the managed run reads.
func (s *Handlers) RegisterMCPDeployments(r *mcp.Registry) {
	s.RegisterMCPDeployControls(r)
	defer r.LabelDescriptions("[research]")
	op.MCP(r,
		devapi.Bind(s, op.Meta{Name: "list_deployments", Level: op.Read, Idempotent: true, Summary: "List the latest 50 managed paper deployments"},
			func(context.Context, struct{}) ([]deploy.Summary, error) {
				return deploy.Summaries(s.deployment.Runs.List()), nil
			}),
		devapi.Bind(s, op.Meta{Name: "get_deployment", Level: op.Read, Idempotent: true, Summary: "Read status for a managed paper deployment ID"},
			func(_ context.Context, in deploy.RunIn) (deploy.Summary, error) {
				run, err := s.deployment.Run(in.ID)
				return run.Summary(), err
			}))
}
