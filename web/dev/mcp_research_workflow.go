package dev

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/mcp"
)

type researchRunArgs struct {
	RunDir string `json:"run_dir" jsonschema:"Research run directory. Use an absolute path or a path relative to the server working directory."`
}

type researchInitArgs struct {
	researchRunArgs
	SourceName string             `json:"source_name" jsonschema:"Original strategy filename"`
	Source     string             `json:"source" jsonschema:"Original strategy source text to freeze"`
	Config     string             `json:"config" jsonschema:"Self-contained local research YAML"`
	Markets    map[string]any     `json:"markets" jsonschema:"Banbot market snapshot object"`
	Preset     string             `json:"preset,omitempty" jsonschema:"Protocol preset: default, smoke, or light"`
	Protocol   *research.Protocol `json:"protocol,omitempty" jsonschema:"Optional complete custom protocol object"`
}

type researchStageArgs struct {
	researchRunArgs
	Stage   string  `json:"stage" jsonschema:"conversion, compile, backtest, optimize, or report"`
	Action  string  `json:"action" jsonschema:"start, done, failed, blocked, reopen, or save_text"`
	Note    string  `json:"note,omitempty" jsonschema:"Reason for failed, blocked, or reopen. Blocked reasons start with B1 through B5."`
	Content *string `json:"content,omitempty" jsonschema:"Stage narrative for save_text"`
}

type researchSetProtocolArgs struct {
	researchRunArgs
	Preset   string             `json:"preset,omitempty" jsonschema:"Name of a replacement preset"`
	Protocol *research.Protocol `json:"protocol,omitempty" jsonschema:"Complete replacement protocol object"`
	Reason   string             `json:"reason" jsonschema:"Reason recorded in protocol history"`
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
	Primary  string `json:"primary_trial" jsonschema:"Completed primary holdout or, without holdout, main completed training trial"`
	Fidelity string `json:"fidelity" jsonschema:"faithful or adapted"`
	Offline  bool   `json:"offline,omitempty" jsonschema:"Use saved evidence and skip independent K-line queries"`
}

type researchSummaryArgs struct {
	researchRunArgs
	Registered bool `json:"registered,omitempty" jsonschema:"Return the run's registered metrics and rating instead of screening trials"`
}

func registerRunTool[T any](s *DevServer, registry *mcp.Registry, name, description string, level mcp.Level,
	path func(T) string, f func(context.Context, *research.Run, T, string) (any, error),
) {
	mcp.Register(registry, name, description, level, func(ctx context.Context, args T, _ *mcp.Source) (any, error) {
		dir, err := s.researchPath(path(args), false)
		if err != nil {
			return nil, err
		}
		run, err := research.OpenRun(dir)
		if err != nil {
			return nil, mcpError("research", "run_dir", boundedDiagnostic(err.Error()))
		}
		defer run.Close()
		result, err := f(ctx, run, args, dir)
		if err != nil {
			if _, ok := err.(*mcp.ToolError); ok {
				return nil, err
			}
			return nil, mcpError("research", "run_dir", boundedDiagnostic(err.Error()))
		}
		return result, nil
	})
}

func (s *DevServer) registerResearchWorkflow(registry *mcp.Registry) {
	mcp.Register(registry, "research_init", "Freeze source, local config and market snapshot in a new research run", mcp.Edit,
		func(_ context.Context, args researchInitArgs, _ *mcp.Source) (any, error) {
			dir, err := s.researchPath(args.RunDir, true)
			if err != nil {
				return nil, err
			}
			p, err := selectResearchProtocol(args.Preset, args.Protocol)
			if err != nil {
				return nil, err
			}
			markets, err := json.Marshal(args.Markets)
			if err != nil {
				return nil, mcpError("validation", "markets", "invalid market snapshot")
			}
			if err := research.InitContents(research.InitOptions{Dir: dir, Protocol: p}, args.SourceName,
				[]byte(args.Source), []byte(args.Config), markets); err != nil {
				return nil, mcpError("research", "run_dir", boundedDiagnostic(err.Error()))
			}
			return map[string]string{"run_dir": dir, "workspace": filepath.Join(dir, "workspace")}, nil
		})
	runPath := func(a researchRunArgs) string { return a.RunDir }
	registerRunTool(s, registry, "research_status", "Read stage status and action history", mcp.Read, runPath,
		func(_ context.Context, run *research.Run, _ researchRunArgs, _ string) (any, error) {
			return run.Stages()
		})
	registerRunTool(s, registry, "research_stage", "Record a stage transition or save its narrative evidence", mcp.Edit,
		func(a researchStageArgs) string { return a.RunDir },
		func(_ context.Context, run *research.Run, a researchStageArgs, _ string) (any, error) {
			if a.Action == "save_text" {
				if a.Content == nil {
					return nil, mcpError("validation", "content", "stage text is required")
				}
				return map[string]string{"stage": a.Stage}, run.SaveStageText(a.Stage, *a.Content)
			}
			return run.Stage(a.Stage, a.Action, a.Note)
		})
	registerRunTool(s, registry, "research_protocol", "Read the active protocol, deviations, and revision history", mcp.Read, runPath,
		func(_ context.Context, run *research.Run, _ researchRunArgs, _ string) (any, error) {
			return run.Protocol()
		})
	registerRunTool(s, registry, "research_set_protocol", "Replace a run protocol and record the reason", mcp.Edit,
		func(a researchSetProtocolArgs) string { return a.RunDir },
		func(_ context.Context, run *research.Run, a researchSetProtocolArgs, _ string) (any, error) {
			p, err := selectResearchProtocol(a.Preset, a.Protocol)
			if err != nil {
				return nil, err
			}
			return run.SetProtocol(*p, a.Reason)
		})
	registerRunTool(s, registry, "research_plan", "Append or generate trial rows, or withdraw an unsubmitted row with a reason", mcp.Edit,
		func(a researchPlanArgs) string { return a.RunDir },
		func(_ context.Context, run *research.Run, a researchPlanArgs, _ string) (any, error) {
			return run.Plan(a.Plan)
		})
	registerRunTool(s, registry, "research_advance", "Submit or poll one matrix trial. Repeat with the same run directory to resume.", mcp.Run, runPath,
		func(ctx context.Context, run *research.Run, _ researchRunArgs, dir string) (any, error) {
			return s.advanceResearch(ctx, run, dir, false)
		})
	registerRunTool(s, registry, "research_revalidate", "Save a frozen window plan or advance one trial from the existing plan", mcp.Edit,
		func(a researchRevalidationArgs) string { return a.RunDir },
		func(ctx context.Context, run *research.Run, a researchRevalidationArgs, dir string) (any, error) {
			if a.Plan != nil {
				return a.Plan, run.SetRevalidation(*a.Plan)
			}
			return s.advanceResearch(ctx, run, dir, true)
		})
	registerRunTool(s, registry, "research_audit", "Recompute and write audit, rating, report evidence and metrics. Online audits are synchronous and may take longer on runs with many fills.", mcp.Edit,
		func(a researchAuditArgs) string { return a.RunDir },
		func(ctx context.Context, run *research.Run, a researchAuditArgs, dir string) (any, error) {
			var source research.BarSource
			if !a.Offline {
				if err := s.researchWorkspace(dir); err != nil {
					return nil, err
				}
				source = s.ResearchBarSource()
			}
			result, err := run.AuditRunContext(ctx, a.Primary, a.Fidelity, source)
			if source != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
				return nil, fmt.Errorf("online audit interrupted: %w. Audits with many fills may take longer. Repeat the same call to recompute", err)
			}
			return result, err
		})
	registerRunTool(s, registry, "research_check", "Verify the run directory offline and list skipped external checks", mcp.Read, runPath,
		func(_ context.Context, run *research.Run, _ researchRunArgs, _ string) (any, error) {
			return run.Check()
		})
	registerRunTool(s, registry, "research_register_metrics", "Verify and register the current metrics and rating in the run", mcp.Edit, runPath,
		func(_ context.Context, run *research.Run, _ researchRunArgs, _ string) (any, error) {
			return run.RegisterMetrics()
		})
	registerRunTool(s, registry, "research_summary", "Read screening metrics or the verified run registration", mcp.Read,
		func(a researchSummaryArgs) string { return a.RunDir },
		func(_ context.Context, run *research.Run, a researchSummaryArgs, _ string) (any, error) {
			if a.Registered {
				return run.RegisteredMetrics()
			}
			return run.ScreenSummary()
		})
	registerRunTool(s, registry, "research_prune_preview", "Verify a completed run and preview safe workspace cleanup", mcp.Read, runPath,
		func(_ context.Context, run *research.Run, _ researchRunArgs, _ string) (any, error) {
			return run.Prune(false)
		})
	registerRunTool(s, registry, "research_prune", "Apply or resume verified workspace cleanup", mcp.Edit, runPath,
		func(_ context.Context, run *research.Run, _ researchRunArgs, _ string) (any, error) {
			return run.Prune(true)
		})
}

func selectResearchProtocol(preset string, p *research.Protocol) (*research.Protocol, error) {
	if p != nil {
		if preset != "" {
			return nil, mcpError("validation", "protocol", "provide either a preset or a full protocol")
		}
		return p, nil
	}
	resolved, err := research.Preset(preset)
	if err != nil {
		return nil, mcpError("validation", "preset", err.Error())
	}
	return &resolved, nil
}

func (s *DevServer) advanceResearch(ctx context.Context, run *research.Run, dir string, frozen bool) (any, error) {
	if err := s.researchWorkspace(dir); err != nil {
		return nil, err
	}
	if err := run.WorkspaceBinaryMatches(); err != nil {
		return nil, mcpError("binary", "run_dir", boundedDiagnostic(err.Error()))
	}
	return run.Advance(ctx, s.ResearchBackend(), frozen)
}
