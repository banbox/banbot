package dev

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

const (
	mcpMaxNote    = 2000
	mcpMaxDeleted = 50
)

type mcpNoteArgs struct {
	mcpTaskArgs
	Note string `json:"note" jsonschema:"New note text, at most 2000 characters. Empty clears the note"`
	Key  string `json:"idempotency_key"`
}

type mcpDeleteReportsArgs struct {
	TaskIDs []int64 `json:"task_ids" jsonschema:"1 to 50 finished backtest task IDs"`
	Confirm bool    `json:"confirm,omitempty" jsonschema:"False lists what would be deleted. Set true after the user approved"`
	Key     string  `json:"idempotency_key"`
}

type mcpBenchmarkArgs struct {
	mcpTaskArgs
	Symbol string `json:"symbol,omitempty" jsonschema:"Benchmark symbol; defaults to the report's own"`
}

type mcpTrialDetailArgs struct {
	mcpTaskArgs
	Trial string `json:"trial" jsonschema:"12 character trial ID from get_optimize_trials"`
}

type mcpNewStrategyArgs struct {
	Folder string `json:"folder" jsonschema:"Project relative package folder, for example strategy"`
	Name   string `json:"name" jsonschema:"Go identifier for the new strategy"`
	Key    string `json:"idempotency_key"`
}

type mcpStrategyFileArgs struct {
	Op      string `json:"op" jsonschema:"rename or delete"`
	Path    string `json:"path" jsonschema:"Project relative .go file"`
	Target  string `json:"target,omitempty" jsonschema:"rename only: new file name in the same folder, ending in .go"`
	Confirm bool   `json:"confirm,omitempty" jsonschema:"Delete only: false describes the change. Set true after the user approved"`
	Key     string `json:"idempotency_key"`
}

var mcpGoFileName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}\.go$`)

func (s *DevServer) registerMCPBacktestManagement(r *mcp.Registry) {
	op.RegisterTool(r, "get_backtest_benchmark", "Compare a finished backtest against buy-and-hold of a benchmark symbol over the same window. Use it to judge whether a strategy beats the market", mcp.Read,
		func(ctx context.Context, args mcpBenchmarkArgs, source *mcp.Source) (any, error) {
			if _, err := s.mcpTask(ctx, args.TaskID, source, true); err != nil {
				return nil, err
			}
			if len(args.Symbol) > 100 {
				return nil, mcpError("validation", "symbol", "symbol is too long")
			}
			out, err := s.getBacktestBenchmarkCore(ctx, benchmarkArgs{TaskID: args.TaskID, Symbol: args.Symbol})
			if err != nil {
				return nil, fiberToolError(err)
			}
			return out, nil
		})
	op.RegisterTool(r, "get_opt_trial_detail", "Read the stored detail of one optimization trial, including its parameters and per-window metrics. Use it after get_optimize_trials to examine a promising trial", mcp.Read,
		func(ctx context.Context, args mcpTrialDetailArgs, source *mcp.Source) (any, error) {
			if !optimizeTrialID.MatchString(args.Trial) {
				return nil, mcpError("validation", "trial", "expected a 12 character trial ID")
			}
			if task, err := s.mcpTask(ctx, args.TaskID, source, false); err != nil {
				return nil, err
			} else if task.Mode != optimizeMode {
				return nil, mcpError("lookup", "task_id", "optimization task was not found")
			}
			out, err := s.getOptimizeDetailCore(ctx, args.TaskID, args.Trial)
			if err != nil {
				return nil, fiberToolError(err)
			}
			return out, nil
		})
	op.RegisterTool(r, "get_task_artifact", "Read the name and size of the downloadable file produced by a finished build task. The file itself is downloaded from the Web UI task center", mcp.Read,
		func(ctx context.Context, args mcpTaskArgs, source *mcp.Source) (any, error) {
			if args.TaskID <= 0 {
				return nil, mcpError("validation", "task_id", "expected a positive task ID")
			}
			source.TaskID = &args.TaskID
			task, err := s.lookupCenterTask(ctx, args.TaskID)
			if err != nil {
				return nil, mcpResearchTaskError(err, "lookup", "task_id")
			}
			var info buildTaskInfo
			if task.Mode != buildTaskMode || json.Unmarshal([]byte(task.Info), &info) != nil {
				return nil, mcpError("lookup", "task_id", "the task has no downloadable artifact")
			}
			stage, _ := mcpTaskLifecycle(task.Status)
			return map[string]any{"task_id": task.ID, "stage": stage, "available": info.Artifact && task.Status == ormu.BtStatusDone,
				"name": info.Name, "os": info.OS, "arch": info.Arch, "size": info.Size, "partial": info.Partial,
				"download": "/api/dev/task_artifact?id=" + strconv.FormatInt(task.ID, 10)}, nil
		})
	op.RegisterTool(r, "update_bt_note", "Set the free-text note of a backtest task. Use it to record why a run matters; it changes only the note", mcp.Edit,
		func(ctx context.Context, args mcpNoteArgs, source *mcp.Source) (any, error) {
			if len([]rune(args.Note)) > mcpMaxNote {
				return nil, mcpError("validation", "note", "note is longer than 2000 characters")
			}
			if _, err := s.mcpTask(ctx, args.TaskID, source, true); err != nil {
				return nil, err
			}
			return s.mcpWrites.do("update_bt_note", args.Key, args, func() (any, error) {
				if err := s.handleUpdateNoteCore(updateNoteArgs{TaskID: args.TaskID, Note: args.Note}); err != nil {
					return nil, fiberToolError(err)
				}
				return map[string]any{"code": 200}, nil
			})
		})
	op.RegisterTool(r, "delete_bt_reports", "Delete finished backtest tasks and their report files. Irreversible: call without confirm to list the targets, then repeat with confirm=true once the user approved", mcp.Edit, s.mcpDeleteReports)
	op.RegisterTool(r, "create_strategy", "Create a new Go strategy file from the standard template in a project folder. Use it to start a new strategy; then edit it with save_strategy_source", mcp.Edit,
		func(ctx context.Context, args mcpNewStrategyArgs, _ *mcp.Source) (any, error) {
			if strings.TrimSpace(args.Folder) == "" || strings.TrimSpace(args.Name) == "" {
				return nil, mcpError("validation", "name", "folder and name are required")
			}
			return s.mcpWrites.do("create_strategy", args.Key, args, func() (any, error) {
				if err := s.makeNewStrat(args.Folder, args.Name, false); err != nil {
					return nil, mcpError("create", "name", boundedDiagnostic(err.Error()))
				}
				return map[string]any{"created": filepath.ToSlash(filepath.Join(filepath.Clean(args.Folder), args.Name+".go"))}, nil
			})
		})
	op.RegisterTool(r, "manage_strategy_file", "Rename or delete one Go strategy source file in the project. Use it only on request; delete needs confirm=true after the user approved", mcp.Edit, s.mcpStrategyFile)
}

func (s *DevServer) mcpDeleteReports(ctx context.Context, args mcpDeleteReportsArgs, _ *mcp.Source) (any, error) {
	if len(args.TaskIDs) == 0 || len(args.TaskIDs) > mcpMaxDeleted {
		return nil, mcpError("validation", "task_ids", "provide 1 to 50 task IDs")
	}
	seen := make(map[int64]bool, len(args.TaskIDs))
	targets := make([]map[string]any, 0, len(args.TaskIDs))
	for _, id := range args.TaskIDs {
		if seen[id] {
			return nil, mcpError("validation", "task_ids", "task IDs must be unique")
		}
		seen[id] = true
		task, err := s.mcpTask(ctx, id, &mcp.Source{}, true)
		if err != nil {
			return nil, err
		}
		stage, terminal := mcpTaskLifecycle(task.Status)
		if !terminal {
			return nil, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "validation", Field: "task_ids",
				Reason: "task " + strconv.FormatInt(id, 10) + " is " + stage + "; cancel it first"}
		}
		targets = append(targets, map[string]any{"task_id": id, "stage": stage, "note": boundedDiagnostic(task.Note)})
	}
	if pending, ask := mcpNeedConfirm(args.Confirm, map[string]any{"action": "delete_bt_reports", "targets": targets}); ask {
		return pending, nil
	}
	keyed := args
	keyed.Confirm = false
	return s.mcpWrites.do("delete_bt_reports", args.Key, keyed, func() (any, error) {
		out, err := s.delBacktestReportsCore(delBtReportsArgs{IDs: args.TaskIDs})
		if err != nil {
			return nil, fiberToolError(err)
		}
		return out, nil
	})
}

func (s *DevServer) mcpStrategyFile(ctx context.Context, args mcpStrategyFileArgs, _ *mcp.Source) (any, error) {
	switch args.Op {
	case "rename":
		if !mcpGoFileName.MatchString(args.Target) {
			return nil, mcpError("validation", "target", "expected a file name such as momentum.go")
		}
	case "delete":
		if args.Target != "" {
			return nil, mcpError("validation", "target", "target applies to rename only")
		}
	default:
		return nil, mcpError("validation", "op", "expected rename or delete")
	}
	if args.Op == "delete" && !args.Confirm {
		path, err := s.mcpProjectPath(args.Path, true)
		if err != nil {
			return nil, err
		}
		pending, _ := mcpNeedConfirm(false, map[string]any{"action": "delete_strategy_file", "path": path})
		return pending, nil
	}
	keyed := args
	keyed.Confirm = false
	// The path is resolved inside the idempotent section so a replay after the
	// file moved returns the first result instead of a lookup failure.
	return s.mcpWrites.do("manage_strategy_file", args.Key, keyed, func() (any, error) {
		path, err := s.mcpProjectPath(args.Path, true)
		if err != nil {
			return nil, err
		}
		op := fileOpArgs{Op: args.Op, Path: path}
		if args.Op == "rename" {
			op.Target = args.Target
		}
		if err := s.handleFileOpCore(op); err != nil {
			err = fiberToolError(err)
			var failure *mcp.ToolError
			if errors.As(err, &failure) {
				failure.Field = "path"
			}
			return nil, err
		}
		return map[string]any{"code": 200}, nil
	})
}
