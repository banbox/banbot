package dev

import (
	"context"
	"errors"
	"fmt"

	"github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/fail"
	wresearch "github.com/banbox/banbot/web/workspace/research"
)

type researchRunArgs struct {
	RunDir string `json:"run_dir" validate:"required" jsonschema:"Research run directory. Use an absolute path or a path relative to the server working directory."`
}

type researchInitArgs struct {
	researchRunArgs
	SourceName string             `json:"source_name" validate:"required" jsonschema:"Original strategy filename"`
	Source     string             `json:"source" validate:"required" jsonschema:"Original strategy source text to freeze"`
	Config     string             `json:"config" validate:"required" jsonschema:"Self-contained local research YAML"`
	Markets    map[string]any     `json:"markets" validate:"required" jsonschema:"Banbot market snapshot object"`
	Preset     string             `json:"preset,omitempty" jsonschema:"Protocol preset: default, smoke, or light"`
	Protocol   *research.Protocol `json:"protocol,omitempty" jsonschema:"Optional complete custom protocol object"`
}

type researchStageArgs struct {
	researchRunArgs
	Stage   string  `json:"stage" validate:"required,oneof=conversion compile backtest optimize report" jsonschema:"conversion, compile, backtest, optimize, or report"`
	Action  string  `json:"action" validate:"required,oneof=start done failed blocked reopen save_text" jsonschema:"start, done, failed, blocked, reopen, or save_text"`
	Note    string  `json:"note,omitempty" jsonschema:"Reason for failed, blocked, or reopen. Blocked reasons start with B1 through B5."`
	Content *string `json:"content,omitempty" jsonschema:"Stage narrative for save_text"`
}

func (a *researchStageArgs) Validate() error {
	if a.Action == "save_text" && a.Content == nil {
		return op.Invalid("content", "stage text is required")
	}
	return nil
}

type researchSetProtocolArgs struct {
	researchRunArgs
	Preset   string             `json:"preset,omitempty" jsonschema:"Name of a replacement preset"`
	Protocol *research.Protocol `json:"protocol,omitempty" jsonschema:"Complete replacement protocol object"`
	Reason   string             `json:"reason" validate:"required" jsonschema:"Reason recorded in protocol history"`
}

type researchPlanArgs struct {
	researchRunArgs
	Plan research.MatrixPlan `json:"plan" jsonschema:"Experiment and matrix rows or a withdrawal of an unsubmitted row"`
}

type researchRevalidationArgs struct {
	researchRunArgs
	Plan *research.RevalidationPlan `json:"plan,omitempty" jsonschema:"Save a plan. Omit to submit or poll one frozen revalidation trial."`
}

type researchAuditArgs struct {
	researchRunArgs
	Primary  string `json:"primary_trial" validate:"required" jsonschema:"Completed primary holdout or, without holdout, main completed training trial"`
	Fidelity string `json:"fidelity" validate:"required,oneof=faithful adapted" jsonschema:"faithful or adapted"`
	Offline  bool   `json:"offline,omitempty" jsonschema:"Use saved evidence and skip independent K-line queries"`
}

type researchSummaryArgs struct {
	researchRunArgs
	Registered bool `json:"registered,omitempty" jsonschema:"Return the run's registered metrics and rating instead of screening trials"`
}

// runOp defines a research tool that works on one opened run. The run is opened and closed around f; the tool
// has no REST route.
func runOp[In, Out any](s *DevServer, name, summary string, level mcp.Level, runDir func(*In) string,
	f func(ctx context.Context, run *research.Run, in In, dir string) (Out, error),
) op.Op {
	return op.Operation[*DevServer, In, Out]{
		Meta: op.Meta{Name: name, Summary: summary, Level: level, MaxBytes: 8 << 20},
		Handle: func(ctx context.Context, s *DevServer, in In) (Out, error) {
			out, err := wresearch.WithRun(s.researchSpace(), runDir(&in), func(run *research.Run, dir string) (Out, error) {
				return f(ctx, run, in, dir)
			})
			return out, workspaceError(err)
		},
	}.Bind(s)
}

// researchWorkflowOps are the tools of the research MCP server that drive a strategy research run.
func (s *DevServer) researchWorkflowOps() []op.Op {
	runDir := func(a *researchRunArgs) string { return a.RunDir }
	return []op.Op{
		op.Operation[*DevServer, researchInitArgs, map[string]string]{
			Meta: op.Meta{Name: "research_init", Level: op.Edit, Summary: "Freeze source, local config and market snapshot in a new research run"},
			Handle: func(_ context.Context, s *DevServer, a researchInitArgs) (map[string]string, error) {
				protocol, err := wresearch.SelectProtocol(a.Preset, a.Protocol)
				if err != nil {
					return nil, workspaceError(err)
				}
				out, err := s.researchSpace().InitRun(a.RunDir, a.SourceName, a.Source, a.Config, a.Markets, protocol)
				return out, workspaceError(err)
			},
		}.Bind(s),
		runOp(s, "research_status", "Read stage status and action history", op.Read, runDir,
			func(_ context.Context, run *research.Run, _ researchRunArgs, _ string) (research.StageState, error) {
				return run.Stages()
			}),
		runOp(s, "research_stage", "Record a stage transition or save its narrative evidence", op.Edit,
			func(a *researchStageArgs) string { return a.RunDir },
			func(_ context.Context, run *research.Run, a researchStageArgs, _ string) (any, error) {
				if a.Action == "save_text" {
					return map[string]string{"stage": a.Stage}, run.SaveStageText(a.Stage, *a.Content)
				}
				return run.Stage(a.Stage, a.Action, a.Note)
			}),
		runOp(s, "research_protocol", "Read the active protocol, deviations, and revision history", op.Read, runDir,
			func(_ context.Context, run *research.Run, _ researchRunArgs, _ string) (research.ProtocolState, error) {
				return run.Protocol()
			}),
		runOp(s, "research_set_protocol", "Replace a run protocol and record the reason", op.Edit,
			func(a *researchSetProtocolArgs) string { return a.RunDir },
			func(_ context.Context, run *research.Run, a researchSetProtocolArgs, _ string) (research.ProtocolState, error) {
				p, err := wresearch.SelectProtocol(a.Preset, a.Protocol)
				if err != nil {
					return research.ProtocolState{}, err
				}
				return run.SetProtocol(*p, a.Reason)
			}),
		runOp(s, "research_plan", "Append or generate trial rows, or withdraw an unsubmitted row with a reason", op.Edit,
			func(a *researchPlanArgs) string { return a.RunDir },
			func(_ context.Context, run *research.Run, a researchPlanArgs, _ string) ([]research.Trial, error) {
				return run.Plan(a.Plan)
			}),
		runOp(s, "research_advance", "Submit or poll one matrix trial. Repeat with the same run directory to resume.", op.Run, runDir,
			func(ctx context.Context, run *research.Run, _ researchRunArgs, dir string) (research.Progress, error) {
				return s.advanceResearch(ctx, run, dir, false)
			}),
		runOp(s, "research_revalidate", "Save a frozen window plan or advance one trial from the existing plan", op.Edit,
			func(a *researchRevalidationArgs) string { return a.RunDir },
			func(ctx context.Context, run *research.Run, a researchRevalidationArgs, dir string) (any, error) {
				if a.Plan != nil {
					return a.Plan, run.SetRevalidation(*a.Plan)
				}
				return s.advanceResearch(ctx, run, dir, true)
			}),
		runOp(s, "research_audit", "Recompute and write audit, rating, report evidence and metrics. Online audits are synchronous and may take longer on runs with many fills.", op.Edit,
			func(a *researchAuditArgs) string { return a.RunDir },
			func(ctx context.Context, run *research.Run, a researchAuditArgs, dir string) (research.CheckResult, error) {
				var source research.BarSource
				if !a.Offline {
					if err := s.researchSpace().CheckWorkspace(dir); err != nil {
						return research.CheckResult{}, err
					}
					source = s.ResearchBarSource()
				}
				result, err := run.AuditRunContext(ctx, a.Primary, a.Fidelity, source)
				if source != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
					return result, fmt.Errorf("online audit interrupted: %w. Audits with many fills may take longer. Repeat the same call to recompute", err)
				}
				return result, err
			}),
		runOp(s, "research_check", "Verify the run directory offline and list skipped external checks", op.Read, runDir,
			func(_ context.Context, run *research.Run, _ researchRunArgs, _ string) (research.CheckResult, error) {
				return run.Check()
			}),
		runOp(s, "research_register_metrics", "Verify and register the current metrics and rating in the run", op.Edit, runDir,
			func(_ context.Context, run *research.Run, _ researchRunArgs, _ string) (research.CheckResult, error) {
				return run.RegisterMetrics()
			}),
		runOp(s, "research_summary", "Read screening metrics or the verified run registration", op.Read,
			func(a *researchSummaryArgs) string { return a.RunDir },
			func(_ context.Context, run *research.Run, a researchSummaryArgs, _ string) (any, error) {
				if a.Registered {
					return run.RegisteredMetrics()
				}
				return run.ScreenSummary()
			}),
		runOp(s, "research_prune_preview", "Verify a completed run and preview safe workspace cleanup", op.Read, runDir,
			func(_ context.Context, run *research.Run, _ researchRunArgs, _ string) (research.PrunePlan, error) {
				return run.Prune(false)
			}),
		runOp(s, "research_prune", "Apply or resume verified workspace cleanup", op.Edit, runDir,
			func(_ context.Context, run *research.Run, _ researchRunArgs, _ string) (research.PrunePlan, error) {
				return run.Prune(true)
			}),
	}
}

func (s *DevServer) registerResearchWorkflow(registry *mcp.Registry) {
	op.MCP(registry, s.researchWorkflowOps()...)
}

func (s *DevServer) advanceResearch(ctx context.Context, run *research.Run, dir string, frozen bool) (research.Progress, error) {
	if err := s.researchSpace().CheckWorkspace(dir); err != nil {
		return research.Progress{}, err
	}
	if err := run.WorkspaceBinaryMatches(); err != nil {
		return research.Progress{}, fail.Failed("binary", "run_dir", fail.Bounded(err.Error()))
	}
	return run.Advance(ctx, s.ResearchBackend(), frozen)
}
