package backtest

import (
	"context"
	"errors"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/artifact"
	"github.com/banbox/banbot/web/workspace/btops"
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

func (s *Handlers) backtestToolOps() []op.Op {
	return []op.Op{
		devapi.Pure(devapi.McpMeta("backtest_preflight", "Validate editor YAML and inspect local K-line coverage", op.Read),
			func(ctx context.Context, in mcpPreflightIn) (*common.BacktestInspection, error) {
				inspection, err := s.BacktestPreflightInspection(ctx, &in.PreflightArgs)
				if err != nil {
					if param, ok := config.AsBadParamError(err); ok {
						return nil, devapi.McpError("preflight", "run_policy.params", param.Error())
					}
					return nil, devapi.McpError("preflight", "configs", fail.Bounded(err.Error()))
				}
				inspection.EffectiveConfig = ""
				return inspection, nil
			}),
		devapi.Pure(devapi.McpMeta("submit_backtest", "Queue a backtest from inline YAML and return its persistent task ID", op.Run),
			func(ctx context.Context, in mcpBacktestSubmitIn) (map[string]any, error) {
				if len(in.Paths) == 0 {
					in.Paths = artifact.DefaultPaths(in.Configs)
				}
				payload := &RunBacktestArgs{Configs: in.Configs, Paths: in.Paths, Separate: in.Separate}
				submission, err := devapi.NewMCPSubmission("backtest", in.Key, payload)
				if err != nil {
					return nil, err
				}
				task, err := s.SubmitBacktest(ctx, payload, submission)
				if err != nil {
					return nil, devapi.McpResearchTaskError(err, "submission", "configs")
				}
				devapi.SetMCPTaskSource(op.SourceFrom(ctx), task)
				return s.Report.View(ctx, task)
			}),
		devapi.Pure(devapi.McpMeta("get_task", "Read a persistent task status, optionally waiting for progress notifications", op.Read),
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
	Op      string `json:"op" validate:"required,oneof=rename delete" jsonschema:"rename or delete"`
	Path    string `json:"path" validate:"required" jsonschema:"Project relative .go file"`
	Target  string `json:"target,omitempty" jsonschema:"rename only: new file name in the same folder, ending in .go"`
	Confirm bool   `json:"confirm,omitempty" jsonschema:"Delete only: false describes the change. Set true after the user approved"`
	Key     string `json:"idempotency_key" validate:"required,max=128"`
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
		devapi.Pure(devapi.McpMeta("manage_strategy_file", "Rename or delete one Go strategy source file in the project. Use it only on request; delete needs confirm=true after the user approved", op.Edit), s.strategyFile),
	}
}

func (s *Handlers) strategyFile(_ context.Context, in mcpStrategyFileIn) (strategyFileOut, error) {
	if in.Op == "delete" && !in.Confirm {
		path, err := s.McpProjectPath(in.Path, true)
		if err != nil {
			return strategyFileOut{}, err
		}
		prompt, _ := btops.NeedConfirm(false, "delete_strategy_file")
		return strategyFileOut{ConfirmOut: prompt, Path: path}, nil
	}
	keyed := in
	keyed.Confirm = false
	// The path is resolved inside the idempotent section so a replay after the
	// file moved returns the first result instead of a lookup failure.
	return btops.Idempotent(s.Report, "manage_strategy_file", in.Key, keyed, func() (strategyFileOut, error) {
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
