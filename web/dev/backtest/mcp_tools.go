package backtest

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/artifact"
	"github.com/banbox/banbot/web/workspace/btops"
	"github.com/banbox/banbot/web/workspace/confirm"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/editor"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/report"
	tasks "github.com/banbox/banbot/web/workspace/task"
)

// RegisterMCPBacktest registers the tools that validate, queue and read the status of backtests.
func (s *Handlers) RegisterMCPBacktest(r *mcp.Registry) { op.MCP(r, s.backtestToolOps()...) }

// RegisterArtifactTools registers the bulk queueing, artifact, log and annotation tools of backtests.
func (s *Handlers) RegisterArtifactTools(r *mcp.Registry) { op.MCP(r, s.Report.MCPOps()...) }

// RegisterMCPBacktestManagement registers the benchmark, build artifact and strategy file tools.
func (s *Handlers) RegisterMCPBacktestManagement(r *mcp.Registry) { op.MCP(r, s.strategyOps()...) }

type mcpPreflightIn struct{ PreflightArgs }

func (in *mcpPreflightIn) Validate() error {
	return btops.ArtifactErr(artifact.ValidateConfigs(in.Configs, in.Paths))
}

type mcpBacktestSubmitIn struct {
	PreflightArgs
	Separate bool   `json:"separate,omitempty"`
	Key      string `json:"idempotency_key" validate:"required,max=128" jsonschema:"Caller-chosen key; replaying it with the same arguments returns the first task"`
}

func (in *mcpBacktestSubmitIn) Validate() error {
	return btops.ArtifactErr(artifact.ValidateConfigs(in.Configs, in.Paths))
}

// overlay lays the workspace below the client's configs; fail scrubs its credentials from a failure.
func (s *Handlers) overlay(configs map[string]string, paths []string) (PreflightArgs, func(error) error, error) {
	merged, order, scrub, err := s.Workspace().Under(s.ProjectPath, configs, paths, false)
	if err != nil {
		return PreflightArgs{}, nil, devapi.McpError("validation", "configs", err.Error())
	}
	return PreflightArgs{Configs: merged, Paths: order}, func(err error) error {
		var failure *mcp.ToolError
		if errors.As(err, &failure) {
			failure.Reason = scrub(failure.Reason)
		}
		return err
	}, nil
}

// mcpConfigsHelp says what the inline configs of a backtest must contain.
const mcpConfigsHelp = " configs maps a file name to YAML, laid over the workspace configuration: omit anything the workspace already sets, database.url included (never ask for it; a masked database.url means the workspace one, any other masked value is rejected). Files apply in paths order, later over earlier (default: config.yml, other names, config.local.yml)"

func (s *Handlers) backtestToolOps() []op.Op {
	return []op.Op{
		devapi.Pure(devapi.McpMeta("backtest_preflight", "Check inline backtest YAML before submit_backtest and report local K-line coverage (data_check: reported, not enforced)."+mcpConfigsHelp, op.Read),
			func(ctx context.Context, in mcpPreflightIn) (*common.BacktestInspection, error) {
				if len(in.Paths) == 0 {
					in.Paths = artifact.DefaultPaths(in.Configs)
				}
				args, scrubbed, err := s.overlay(in.Configs, in.Paths)
				if err != nil {
					return nil, err
				}
				inspection, err := s.BacktestPreflightInspection(ctx, &args)
				if err != nil {
					if param, ok := config.AsBadParamError(err); ok {
						return nil, scrubbed(devapi.McpError("preflight", "run_policy.params", param.Error()))
					}
					return nil, scrubbed(devapi.McpResearchTaskError(err, "preflight", "configs"))
				}
				inspection.EffectiveConfig = ""
				return inspection, nil
			}),
		devapi.Pure(devapi.McpMeta("submit_backtest", "Queue a backtest from inline YAML and return its persistent task ID; then poll get_task and read get_backtest_report_snapshot."+mcpConfigsHelp, op.Run),
			func(ctx context.Context, in mcpBacktestSubmitIn) (map[string]any, error) {
				if len(in.Paths) == 0 {
					in.Paths = artifact.DefaultPaths(in.Configs)
				}
				payload := &RunBacktestArgs{Configs: in.Configs, Paths: in.Paths, Separate: in.Separate}
				submission, err := devapi.NewMCPSubmission("backtest", in.Key, payload)
				if err != nil {
					return nil, err
				}
				// the key is bound to what the client sent: a later workspace edit must not turn a replay into a conflict
				args, scrubbed, err := s.overlay(in.Configs, in.Paths)
				if err != nil {
					return nil, err
				}
				payload.Configs, payload.Paths = args.Configs, args.Paths
				task, err := s.SubmitBacktest(ctx, payload, submission)
				if err != nil {
					return nil, scrubbed(devapi.McpResearchTaskError(err, "submission", "configs"))
				}
				devapi.SetMCPTaskSource(op.SourceFrom(ctx), task)
				return s.Report.View(ctx, task)
			}),
		devapi.Pure(devapi.McpMeta("get_task", "Poll one research task (backtest, optimization or download) until terminal, optionally waiting for progress notifications. run_progress gives elapsed time and, while replaying, the approximate simulated date; no_data marks a backtest that processed no candle", op.Read),
			func(ctx context.Context, in McpTaskStatusArgs) (map[string]any, error) {
				view, err := s.McpGetTask(ctx, in, op.SourceFrom(ctx))
				out, _ := view.(map[string]any)
				return out, err
			}),
	}
}

var mcpGoFileName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}\.go$`)

type mcpNewStrategyIn struct {
	Folder string `json:"folder" validate:"required" jsonschema:"Project relative package folder, for example strategy"`
	Name   string `json:"name" validate:"required" jsonschema:"Go identifier for the new strategy"`
	Key    string `json:"idempotency_key" validate:"required,max=128"`
}

func (in *mcpNewStrategyIn) Validate() error {
	if strings.TrimSpace(in.Folder) == "" || strings.TrimSpace(in.Name) == "" {
		return op.Invalid("name", "folder and name are required")
	}
	return nil
}

type mcpStrategyFileIn struct {
	Op        string `json:"op" validate:"required,oneof=rename delete" jsonschema:"rename or delete"`
	Path      string `json:"path" validate:"required" jsonschema:"Project relative .go file"`
	Target    string `json:"target,omitempty" jsonschema:"rename only: new file name in the same folder, ending in .go"`
	Confirm   bool   `json:"confirm,omitempty" jsonschema:"Rejected from MCP clients; only the built-in assistant sets it after the user agreed"`
	ConfirmID string `json:"confirm_id,omitempty" validate:"max=64" jsonschema:"Delete only: ID of the confirmation the user approved in the Web UI"`
	Key       string `json:"idempotency_key" validate:"required,max=128"`
}

func (in *mcpStrategyFileIn) Validate() error {
	switch {
	case in.Op == "rename" && !mcpGoFileName.MatchString(in.Target):
		return op.Invalid("target", "expected a file name such as momentum.go")
	case in.Op == "delete" && in.Target != "":
		return op.Invalid("target", "target applies to rename only")
	}
	return nil
}

type createdOut struct {
	Created string `json:"created"`
}

type strategyFileOut struct {
	report.ConfirmOut
	Path string `json:"path,omitempty"`
	OK   bool   `json:"ok,omitempty"`
}

// strategyOps are the MCP tools that benchmark backtests, describe build artifacts and manage strategy files.
func (s *Handlers) strategyOps() []op.Op {
	return []op.Op{
		devapi.Pure(devapi.McpMeta("get_backtest_benchmark", "Compare a finished backtest against buy-and-hold of a benchmark symbol over the same window. Use it to judge whether a strategy beats the market", op.Read),
			func(ctx context.Context, in report.MCPBenchmarkArgs) (map[string]any, error) {
				if _, err := s.McpTask(ctx, in.TaskID, op.SourceFrom(ctx), true); err != nil {
					return nil, err
				}
				out, err := s.GetBacktestBenchmark(ctx, benchmarkArgs{TaskID: in.TaskID, Symbol: in.Symbol})
				return out, devapi.FiberToolError(err)
			}),
		devapi.Pure(devapi.McpMeta("get_task_artifact", "Read the name and size of the downloadable file produced by a finished build task. The file itself is downloaded from the Web UI task center", op.Read),
			func(ctx context.Context, in devapi.McpTaskArgs) (tasks.ArtifactStatus, error) {
				op.SourceFrom(ctx).TaskID = &in.TaskID
				task, err := s.LookupCenterTask(ctx, in.TaskID)
				if err != nil {
					return tasks.ArtifactStatus{}, devapi.McpResearchTaskError(err, "lookup", "task_id")
				}
				out, ok := tasks.ArtifactOf(task)
				if !ok {
					return out, devapi.McpError("lookup", "task_id", "the task has no downloadable artifact")
				}
				return out, nil
			}),
		devapi.Pure(devapi.McpMeta("create_strategy", "Create a new Go strategy file from the standard template in a project folder. Use it to start a new strategy; then edit it with save_strategy_source", op.Edit),
			func(ctx context.Context, in mcpNewStrategyIn) (createdOut, error) {
				return btops.Idempotent(s.Report, "create_strategy", in.Key, in, func() (createdOut, error) {
					if err := s.Project().NewStrategy(in.Folder, in.Name, false); err != nil {
						return createdOut{}, devapi.McpError("create", "name", fail.Bounded(err.Error()))
					}
					return createdOut{Created: filepath.ToSlash(filepath.Join(filepath.Clean(in.Folder), in.Name+".go"))}, nil
				})
			}),
		devapi.Pure(devapi.McpMeta("manage_strategy_file", "Rename or delete one Go strategy source file in the project. Use it only on request; delete first returns a confirmation the user approves in the Web UI (confirm_url), then repeat the identical call with confirm_id", op.Edit), s.strategyFile),
	}
}

func (s *Handlers) strategyFile(ctx context.Context, in mcpStrategyFileIn) (strategyFileOut, error) {
	keyed := in
	keyed.Confirm, keyed.ConfirmID = false, ""
	var call confirm.Call
	// Only delete needs a confirmation; confirm=true is refused from MCP clients on rename too.
	if in.Op == "delete" || in.Confirm {
		var path string
		call = confirm.Call{Tool: "manage_strategy_file", Args: keyed, Confirm: in.Confirm, ID: in.ConfirmID,
			Describe: func() (map[string]any, any, error) {
				var err error
				if path, err = s.McpProjectPath(in.Path, true); err != nil {
					return nil, nil, err
				}
				return s.fileTarget(path)
			}}
		prompt, err := s.McpWrites.Confirms.Ask(ctx, call)
		if err != nil {
			return strategyFileOut{}, err
		}
		if prompt != nil {
			return strategyFileOut{ConfirmOut: btops.Prompt(prompt, "delete_strategy_file"), Path: path}, nil
		}
	}
	// The path is resolved inside the idempotent section so a replay after the
	// file moved returns the first result instead of a lookup failure.
	return btops.Idempotent(s.Report, "manage_strategy_file", in.Key, keyed, func() (strategyFileOut, error) {
		if in.Op == "delete" {
			if err := s.McpWrites.Confirms.Run(ctx, call); err != nil {
				return strategyFileOut{}, err
			}
		}
		path, err := s.McpProjectPath(in.Path, true)
		if err != nil {
			return strategyFileOut{}, err
		}
		req := editor.FileOp{Op: in.Op, Path: path}
		if in.Op == "rename" {
			req.Target = in.Target
		}
		if err := s.Project().FileOp(req); err != nil {
			err = devapi.FiberToolError(err)
			var failure *mcp.ToolError
			if errors.As(err, &failure) {
				failure.Field = "path"
			}
			return strategyFileOut{}, err
		}
		return strategyFileOut{OK: true}, nil
	})
}

// fileTarget describes a strategy file for its delete confirmation: the person sees its identity and size,
// and the content digest binds the approval to it.
func (s *Handlers) fileTarget(path string) (map[string]any, any, error) {
	full, err := s.ProjectPath(path)
	if err != nil {
		return nil, nil, devapi.McpError("lookup", "path", fail.Bounded(err.Error()))
	}
	content, err := os.ReadFile(full)
	if err != nil {
		return nil, nil, err
	}
	digest, err := confirm.Digest(string(content))
	if err != nil {
		return nil, nil, err
	}
	return map[string]any{"file": full, "bytes": len(content), "lines": bytes.Count(content, []byte("\n")),
		"content_digest": digest}, []any{full, digest}, nil
}
