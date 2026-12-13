package research

import (
	"context"

	bresearch "github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

// runOp defines a research tool that works on one opened run. The run is opened and closed around f; the tool
// has no REST route.
func runOp[In, Out any](h Host, name, summary string, level mcp.Level, runDir func(*In) string,
	f func(ctx context.Context, w Workflow, run *bresearch.Run, in In, dir string) (Out, error),
) op.Op {
	return bindOp(h, op.Meta{Name: name, Summary: summary, Level: level, MaxBytes: 8 << 20},
		func(ctx context.Context, in In) (Out, error) {
			w := h.Workflow()
			return WithRun(w.Space, runDir(&in), func(run *bresearch.Run, dir string) (Out, error) {
				return f(ctx, w, run, in, dir)
			})
		})
}

// bindOp builds an operation over a handler; the host maps its workspace failures to the transport's errors.
func bindOp[In, Out any](h Host, meta op.Meta, handle func(context.Context, In) (Out, error)) op.Op {
	return op.Operation[struct{}, In, Out]{Meta: meta, Handle: func(ctx context.Context, _ struct{}, in In) (Out, error) {
		out, err := handle(ctx, in)
		return out, h.Fail(err)
	}}.Bind(struct{}{})
}

// Host is what the workflow tools need from the server.
type Host struct {
	// Workflow builds the workflow bound to the server's run space, backtests and bars.
	Workflow func() Workflow
	// Fail maps a workspace failure to the transport's error.
	Fail func(error) error
}

// WorkflowOps are the tools of the research MCP server that drive a strategy research run.
func WorkflowOps(h Host) []op.Op {
	type W = Workflow
	type R = *bresearch.Run
	type Ctx = context.Context
	dir := func(a *RunArgs) string { return a.RunDir }
	return []op.Op{
		bindOp(h, op.Meta{Name: "research_init", Level: op.Edit, Summary: "Freeze source, local config and market snapshot in a new research run"},
			func(_ Ctx, a InitArgs) (map[string]string, error) { return h.Workflow().Init(a) }),
		runOp(h, "research_status", "Read stage status and action history", op.Read, dir,
			func(_ Ctx, _ W, run R, _ RunArgs, _ string) (bresearch.StageState, error) {
				return run.Stages()
			}),
		runOp(h, "research_stage", "Record a stage transition or save its narrative evidence", op.Edit, func(a *StageArgs) string { return a.RunDir },
			func(ctx Ctx, w W, run R, a StageArgs, _ string) (any, error) { return w.Stage(ctx, run, a) }),
		runOp(h, "research_protocol", "Read the active protocol, deviations, and revision history", op.Read, dir,
			func(_ Ctx, _ W, run R, _ RunArgs, _ string) (bresearch.ProtocolState, error) {
				return run.Protocol()
			}),
		runOp(h, "research_set_protocol", "Replace a run protocol and record the reason", op.Edit, func(a *SetProtocolArgs) string { return a.RunDir },
			func(ctx Ctx, w W, run R, a SetProtocolArgs, _ string) (bresearch.ProtocolState, error) {
				return w.SetProtocol(ctx, run, a)
			}),
		runOp(h, "research_plan", "Append or generate trial rows, or withdraw an unsubmitted row with a reason", op.Edit, func(a *PlanArgs) string { return a.RunDir },
			func(ctx Ctx, _ W, run R, a PlanArgs, _ string) ([]bresearch.Trial, error) {
				return run.Plan(ctx, a.Plan)
			}),
		runOp(h, "research_advance", "Submit or poll one matrix trial. Repeat with the same run directory to resume.", op.Run, dir,
			func(ctx Ctx, w W, run R, _ RunArgs, d string) (bresearch.Progress, error) {
				return w.Advance(ctx, run, d, false)
			}),
		runOp(h, "research_revalidate", "Save a frozen window plan or advance one trial from the existing plan", op.Edit, func(a *RevalidationArgs) string { return a.RunDir },
			func(ctx Ctx, w W, run R, a RevalidationArgs, d string) (any, error) {
				return w.Revalidate(ctx, run, d, a)
			}),
		runOp(h, "research_audit", "Recompute and write audit, rating, report evidence and metrics. Online audits are synchronous and may take longer on runs with many fills.", op.Edit,
			func(a *AuditArgs) string { return a.RunDir },
			func(ctx Ctx, w W, run R, a AuditArgs, d string) (bresearch.CheckResult, error) {
				return w.Audit(ctx, run, d, a)
			}),
		runOp(h, "research_check", "Verify the run directory offline and list skipped external checks", op.Read, dir,
			func(ctx Ctx, _ W, run R, _ RunArgs, _ string) (bresearch.CheckResult, error) {
				return run.Check(ctx)
			}),
		runOp(h, "research_register_metrics", "Verify and register the current metrics and rating in the run", op.Edit, dir,
			func(ctx Ctx, _ W, run R, _ RunArgs, _ string) (bresearch.CheckResult, error) {
				return run.RegisterMetrics(ctx)
			}),
		runOp(h, "research_summary", "Read screening metrics or the verified run registration", op.Read, func(a *SummaryArgs) string { return a.RunDir },
			func(_ Ctx, w W, run R, a SummaryArgs, _ string) (any, error) { return w.Summary(run, a) }),
		runOp(h, "research_prune_preview", "Verify a completed run and preview safe workspace cleanup", op.Read, dir,
			func(ctx Ctx, _ W, run R, _ RunArgs, _ string) (bresearch.PrunePlan, error) {
				return run.Prune(ctx, false)
			}),
		runOp(h, "research_prune", "Apply or resume verified workspace cleanup", op.Edit, dir,
			func(ctx Ctx, _ W, run R, _ RunArgs, _ string) (bresearch.PrunePlan, error) {
				return run.Prune(ctx, true)
			}),
	}
}

// ResultSource is the origin a backtest summary names for its result; empty when it names none.
func ResultSource(summary map[string]any) string {
	source, _ := summary["result_source"].(string)
	return source
}
