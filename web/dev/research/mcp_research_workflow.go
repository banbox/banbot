package research

import (
	"context"

	"github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	wresearch "github.com/banbox/banbot/web/workspace/research"
)

// runOp defines a research tool that works on one opened run. The run is opened and closed around f; the tool
// has no REST route.
func runOp[In, Out any](s *Handlers, name, summary string, level mcp.Level, runDir func(*In) string,
	f func(ctx context.Context, w wresearch.Workflow, run *research.Run, in In, dir string) (Out, error),
) op.Op {
	return common.Bind(s, op.Meta{Name: name, Summary: summary, Level: level, MaxBytes: 8 << 20},
		func(ctx context.Context, in In) (Out, error) {
			w := s.researchWorkflow()
			out, err := wresearch.WithRun(w.Space, runDir(&in), func(run *research.Run, dir string) (Out, error) {
				return f(ctx, w, run, in, dir)
			})
			return out, common.WorkspaceError(err)
		})
}

// researchWorkflowOps are the tools of the research MCP server that drive a strategy research run.
func (s *Handlers) researchWorkflowOps() []op.Op {
	type W = wresearch.Workflow
	type R = *research.Run
	type Ctx = context.Context
	dir := func(a *wresearch.RunArgs) string { return a.RunDir }
	return []op.Op{
		common.WsBind(s, op.Meta{Name: "research_init", Level: op.Edit, Summary: "Freeze source, local config and market snapshot in a new research run"},
			func(_ Ctx, s *Handlers, a wresearch.InitArgs) (map[string]string, error) {
				return s.researchWorkflow().Init(a)
			}),
		runOp(s, "research_status", "Read stage status and action history", op.Read, dir,
			func(_ Ctx, _ W, run R, _ wresearch.RunArgs, _ string) (research.StageState, error) {
				return run.Stages()
			}),
		runOp(s, "research_stage", "Record a stage transition or save its narrative evidence", op.Edit, func(a *wresearch.StageArgs) string { return a.RunDir },
			func(_ Ctx, w W, run R, a wresearch.StageArgs, _ string) (any, error) { return w.Stage(run, a) }),
		runOp(s, "research_protocol", "Read the active protocol, deviations, and revision history", op.Read, dir,
			func(_ Ctx, _ W, run R, _ wresearch.RunArgs, _ string) (research.ProtocolState, error) {
				return run.Protocol()
			}),
		runOp(s, "research_set_protocol", "Replace a run protocol and record the reason", op.Edit, func(a *wresearch.SetProtocolArgs) string { return a.RunDir },
			func(_ Ctx, w W, run R, a wresearch.SetProtocolArgs, _ string) (research.ProtocolState, error) {
				return w.SetProtocol(run, a)
			}),
		runOp(s, "research_plan", "Append or generate trial rows, or withdraw an unsubmitted row with a reason", op.Edit, func(a *wresearch.PlanArgs) string { return a.RunDir },
			func(_ Ctx, _ W, run R, a wresearch.PlanArgs, _ string) ([]research.Trial, error) {
				return run.Plan(a.Plan)
			}),
		runOp(s, "research_advance", "Submit or poll one matrix trial. Repeat with the same run directory to resume.", op.Run, dir,
			func(ctx Ctx, w W, run R, _ wresearch.RunArgs, d string) (research.Progress, error) {
				return w.Advance(ctx, run, d, false)
			}),
		runOp(s, "research_revalidate", "Save a frozen window plan or advance one trial from the existing plan", op.Edit, func(a *wresearch.RevalidationArgs) string { return a.RunDir },
			func(ctx Ctx, w W, run R, a wresearch.RevalidationArgs, d string) (any, error) {
				return w.Revalidate(ctx, run, d, a)
			}),
		runOp(s, "research_audit", "Recompute and write audit, rating, report evidence and metrics. Online audits are synchronous and may take longer on runs with many fills.", op.Edit,
			func(a *wresearch.AuditArgs) string { return a.RunDir },
			func(ctx Ctx, w W, run R, a wresearch.AuditArgs, d string) (research.CheckResult, error) {
				return w.Audit(ctx, run, d, a)
			}),
		runOp(s, "research_check", "Verify the run directory offline and list skipped external checks", op.Read, dir,
			func(_ Ctx, _ W, run R, _ wresearch.RunArgs, _ string) (research.CheckResult, error) {
				return run.Check()
			}),
		runOp(s, "research_register_metrics", "Verify and register the current metrics and rating in the run", op.Edit, dir,
			func(_ Ctx, _ W, run R, _ wresearch.RunArgs, _ string) (research.CheckResult, error) {
				return run.RegisterMetrics()
			}),
		runOp(s, "research_summary", "Read screening metrics or the verified run registration", op.Read, func(a *wresearch.SummaryArgs) string { return a.RunDir },
			func(_ Ctx, w W, run R, a wresearch.SummaryArgs, _ string) (any, error) { return w.Summary(run, a) }),
		runOp(s, "research_prune_preview", "Verify a completed run and preview safe workspace cleanup", op.Read, dir,
			func(_ Ctx, _ W, run R, _ wresearch.RunArgs, _ string) (research.PrunePlan, error) {
				return run.Prune(false)
			}),
		runOp(s, "research_prune", "Apply or resume verified workspace cleanup", op.Edit, dir,
			func(_ Ctx, _ W, run R, _ wresearch.RunArgs, _ string) (research.PrunePlan, error) {
				return run.Prune(true)
			}),
	}
}

func (s *Handlers) RegisterResearchWorkflow(registry *mcp.Registry) {
	op.MCP(registry, s.researchWorkflowOps()...)
}
