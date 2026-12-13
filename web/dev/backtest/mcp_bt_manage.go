package backtest

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/editor"
	"github.com/banbox/banbot/web/workspace/fail"
)

const mcpMaxDeleted = 50

var mcpGoFileName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}\.go$`)

type mcpNoteIn struct {
	common.McpTaskArgs
	Note string `json:"note" validate:"max=2000" jsonschema:"New note text, at most 2000 characters. Empty clears the note"`
	Key  string `json:"idempotency_key" validate:"required,max=128"`
}

type mcpDeleteReportsIn struct {
	TaskIDs []int64 `json:"task_ids" validate:"required,min=1,max=50,unique,dive,gt=0" jsonschema:"1 to 50 finished backtest task IDs"`
	Confirm bool    `json:"confirm,omitempty" jsonschema:"False lists what would be deleted. Set true after the user approved"`
	Key     string  `json:"idempotency_key" validate:"required,max=128"`
}

type mcpBenchmarkIn struct {
	common.McpTaskArgs
	Symbol string `json:"symbol,omitempty" validate:"max=100" jsonschema:"Benchmark symbol; defaults to the report's own"`
}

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

type taskArtifactOut struct {
	TaskID    int64  `json:"task_id"`
	Stage     string `json:"stage"`
	Available bool   `json:"available"`
	Name      string `json:"name"`
	OS        string `json:"os"`
	Arch      string `json:"arch"`
	Size      int64  `json:"size"`
	Partial   bool   `json:"partial"`
	Download  string `json:"download"`
}

type createdOut struct {
	Created string `json:"created"`
}

// confirmOut is the reply of a destructive tool: the plan while confirm is false, the result after.
type confirmOut struct {
	ConfirmationRequired bool   `json:"confirmation_required,omitempty"`
	Next                 string `json:"next,omitempty"`
	Action               string `json:"action,omitempty"`
}

type deleteTarget struct {
	TaskID int64  `json:"task_id"`
	Stage  string `json:"stage"`
	Note   string `json:"note"`
}

type deleteReportsOut struct {
	confirmOut
	Targets []deleteTarget `json:"targets,omitempty"`
	Success int            `json:"success"`
	Fail    int            `json:"fail"`
}

type strategyFileOut struct {
	confirmOut
	Path string `json:"path,omitempty"`
	OK   bool   `json:"ok,omitempty"`
}

// needConfirm is the shared confirm gate: it returns the prompt to show while confirm is false.
func needConfirm(confirm bool, action string) (confirmOut, bool) {
	summary, ask := common.McpNeedConfirm(confirm, map[string]any{})
	if !ask {
		return confirmOut{}, false
	}
	next, _ := summary.(map[string]any)["next"].(string)
	return confirmOut{ConfirmationRequired: true, Next: next, Action: action}, true
}

// idempotent runs a write once per key and returns the first result on a replay.
func idempotent[T any](s *Handlers, tool, key string, args any, run func() (T, error)) (T, error) {
	value, err := s.McpWrites.Do(tool, key, args, func() (any, error) { return run() })
	out, _ := value.(T)
	return out, err
}

func (s *Handlers) RegisterMCPBacktestManagement(r *mcp.Registry) {
	op.MCP(r, s.backtestManageOps()...)
}

// backtestManageOps are the MCP tools that annotate, delete and describe backtests and strategy files.
func (s *Handlers) backtestManageOps() []op.Op {
	return []op.Op{
		common.Bind(s, common.McpMeta("get_backtest_benchmark", "Compare a finished backtest against buy-and-hold of a benchmark symbol over the same window. Use it to judge whether a strategy beats the market", op.Read),
			func(ctx context.Context, in mcpBenchmarkIn) (map[string]any, error) {
				if _, err := s.McpTask(ctx, in.TaskID, op.SourceFrom(ctx), true); err != nil {
					return nil, err
				}
				out, err := s.GetBacktestBenchmark(ctx, benchmarkArgs{TaskID: in.TaskID, Symbol: in.Symbol})
				return out, common.FiberToolError(err)
			}),
		common.Bind(s, common.McpMeta("get_task_artifact", "Read the name and size of the downloadable file produced by a finished build task. The file itself is downloaded from the Web UI task center", op.Read),
			func(ctx context.Context, in common.McpTaskArgs) (taskArtifactOut, error) {
				op.SourceFrom(ctx).TaskID = &in.TaskID
				task, err := s.LookupCenterTask(ctx, in.TaskID)
				if err != nil {
					return taskArtifactOut{}, common.McpResearchTaskError(err, "lookup", "task_id")
				}
				var info common.BuildTaskInfo
				if task.Mode != common.BuildTaskMode || json.Unmarshal([]byte(task.Info), &info) != nil {
					return taskArtifactOut{}, common.McpError("lookup", "task_id", "the task has no downloadable artifact")
				}
				stage, _ := mcpTaskLifecycle(task.Status)
				return taskArtifactOut{TaskID: task.ID, Stage: stage, Available: info.Artifact && task.Status == ormu.BtStatusDone,
					Name: info.Name, OS: info.OS, Arch: info.Arch, Size: info.Size, Partial: info.Partial,
					Download: "/api/dev/task_artifact?id=" + strconv.FormatInt(task.ID, 10)}, nil
			}),
		common.Bind(s, common.McpMeta("update_bt_note", "Set the free-text note of a backtest task. Use it to record why a run matters; it changes only the note", op.Edit),
			func(ctx context.Context, in mcpNoteIn) (op.Ack, error) {
				if _, err := s.McpTask(ctx, in.TaskID, op.SourceFrom(ctx), true); err != nil {
					return op.Ack{}, err
				}
				return idempotent(s, "update_bt_note", in.Key, in, func() (op.Ack, error) {
					if err := s.setTaskNote(ctx, in.TaskID, in.Note); err != nil {
						return op.Ack{}, common.FiberToolError(err)
					}
					return op.Ack{OK: true}, nil
				})
			}),
		common.Bind(s, common.McpMeta("delete_bt_reports", "Delete finished backtest tasks and their report files. Irreversible: call without confirm to list the targets, then repeat with confirm=true once the user approved", op.Edit), s.mcpDeleteReports),
		common.Bind(s, common.McpMeta("create_strategy", "Create a new Go strategy file from the standard template in a project folder. Use it to start a new strategy; then edit it with save_strategy_source", op.Edit),
			func(ctx context.Context, in mcpNewStrategyIn) (createdOut, error) {
				return idempotent(s, "create_strategy", in.Key, in, func() (createdOut, error) {
					if err := s.Project().NewStrategy(in.Folder, in.Name, false); err != nil {
						return createdOut{}, common.McpError("create", "name", fail.Bounded(err.Error()))
					}
					return createdOut{Created: filepath.ToSlash(filepath.Join(filepath.Clean(in.Folder), in.Name+".go"))}, nil
				})
			}),
		common.Bind(s, common.McpMeta("manage_strategy_file", "Rename or delete one Go strategy source file in the project. Use it only on request; delete needs confirm=true after the user approved", op.Edit), s.mcpStrategyFile),
	}
}

func (s *Handlers) mcpDeleteReports(ctx context.Context, in mcpDeleteReportsIn) (deleteReportsOut, error) {
	targets := make([]deleteTarget, 0, len(in.TaskIDs))
	for _, id := range in.TaskIDs {
		task, err := s.McpTask(ctx, id, &mcp.Source{}, true)
		if err != nil {
			return deleteReportsOut{}, err
		}
		stage, terminal := mcpTaskLifecycle(task.Status)
		if !terminal {
			return deleteReportsOut{}, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "validation", Field: "task_ids",
				Reason: "task " + strconv.FormatInt(id, 10) + " is " + stage + "; cancel it first"}
		}
		targets = append(targets, deleteTarget{TaskID: id, Stage: stage, Note: fail.Bounded(task.Note)})
	}
	if prompt, ask := needConfirm(in.Confirm, "delete_bt_reports"); ask {
		return deleteReportsOut{confirmOut: prompt, Targets: targets}, nil
	}
	keyed := in
	keyed.Confirm = false
	return idempotent(s, "delete_bt_reports", in.Key, keyed, func() (deleteReportsOut, error) {
		out, err := s.deleteReports(ctx, in.TaskIDs, nil)
		if err != nil {
			return deleteReportsOut{}, common.FiberToolError(err)
		}
		return deleteReportsOut{Success: out.Success, Fail: out.Fail}, nil
	})
}

func (s *Handlers) mcpStrategyFile(_ context.Context, in mcpStrategyFileIn) (strategyFileOut, error) {
	if in.Op == "delete" && !in.Confirm {
		path, err := s.McpProjectPath(in.Path, true)
		if err != nil {
			return strategyFileOut{}, err
		}
		prompt, _ := needConfirm(false, "delete_strategy_file")
		return strategyFileOut{confirmOut: prompt, Path: path}, nil
	}
	keyed := in
	keyed.Confirm = false
	// The path is resolved inside the idempotent section so a replay after the
	// file moved returns the first result instead of a lookup failure.
	return idempotent(s, "manage_strategy_file", in.Key, keyed, func() (strategyFileOut, error) {
		path, err := s.McpProjectPath(in.Path, true)
		if err != nil {
			return strategyFileOut{}, err
		}
		req := editor.FileOp{Op: in.Op, Path: path}
		if in.Op == "rename" {
			req.Target = in.Target
		}
		if err := s.Project().FileOp(req); err != nil {
			err = common.FiberToolError(err)
			var failure *mcp.ToolError
			if errors.As(err, &failure) {
				failure.Field = "path"
			}
			return strategyFileOut{}, err
		}
		return strategyFileOut{OK: true}, nil
	})
}
