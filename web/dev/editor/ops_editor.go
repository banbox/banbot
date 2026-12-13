package editor

import (
	"context"
	"fmt"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/editor"
	"github.com/banbox/banbot/web/workspace/strategy"
	"net/http"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

type strategyTreeOut struct {
	Items []editor.FileNode `json:"items"`
}

type availableStratsOut struct {
	Strategies []string `json:"strategies"`
}

type newStratIn struct {
	Folder        string `json:"folder" validate:"required"`
	Name          string `json:"name" validate:"required"`
	AgentScaffold bool   `json:"agent_scaffold,omitempty"`
}

type editorTextIn struct {
	Path string `json:"path" query:"path" validate:"required" jsonschema:"Project relative path, or a $ / @ data directory alias"`
}

type editorTextOut struct {
	Data   string `json:"data" jsonschema:"File content"`
	Digest string `json:"digest" jsonschema:"Revision digest to send back when saving"`
}

type editorTextsIn struct {
	Paths []string `json:"paths" query:"paths" validate:"required,min=1,max=20"`
}

type editorTextsOut struct {
	// Files maps each requested path that exists to its content.
	Files map[string]string `json:"files"`
}

type editorSaveOut struct {
	Digest string `json:"digest"`
}

type buildOut struct {
	TaskID int64 `json:"task_id"`
}

type buildEnvsOut struct {
	Items []string `json:"items"`
}

// dataToolsIn starts one data maintenance task: download, export, import, purge or correct.
type dataToolsIn struct {
	Action string `json:"action" validate:"required,oneof=download export import purge correct"`
	Folder string `json:"folder,omitempty" jsonschema:"export and import: folder of the data directory"`
	// Market is the label of the runtime market; it may be empty when the runtime has one market.
	Market      string   `json:"market,omitempty"`
	Pairs       []string `json:"pairs,omitempty"`
	Periods     []string `json:"periods,omitempty"`
	StartMs     int64    `json:"startMs,omitempty"`
	EndMs       int64    `json:"endMs,omitempty"`
	Force       bool     `json:"force,omitempty" jsonschema:"Run without the confirmation step; a first call without it fails with a conflict that describes the plan"`
	Concurrency int      `json:"concurrency,omitempty"`
	Config      string   `json:"config,omitempty"`
}

// dataToolsOut names the task center entry of the started task, when one exists.
type dataToolsOut struct {
	TaskID *int64 `json:"task_id,omitempty"`
}

func (in dataToolsIn) args() *DataToolsArgs {
	return &DataToolsArgs{Action: in.Action, Folder: in.Folder, Market: in.Market, Pairs: in.Pairs, Periods: in.Periods,
		StartMs: in.StartMs, EndMs: in.EndMs, Force: in.Force, Concurrency: in.Concurrency, Config: in.Config}
}

// editorOps are the strategy editor, build and data maintenance operations under /api/dev.
func (s *Handlers) editorOps() []op.Op {
	return []op.Op{
		common.Bind(s, common.RouteMeta("get_strategy_tree", "/strat_tree", "List the files of the strategy project", op.Read),
			func(context.Context, struct{}) (strategyTreeOut, error) {
				nodes, err := s.Project().Tree()
				return strategyTreeOut{Items: nodes}, err
			}),
		common.Bind(s, common.RouteMeta("list_available_strategies", "/available_strats", "List the time-series strategy names the built binary offers", op.Read),
			func(ctx context.Context, _ struct{}) (availableStratsOut, error) {
				names, err := availableStrategies(ctx)
				return availableStratsOut{Strategies: names}, err
			}),
		common.Bind(s, common.RouteMeta("edit_project_file", "/file_op", "Create, rename, move, copy or delete a file or folder of the strategy project", op.Edit),
			func(_ context.Context, in editor.FileOp) (op.Ack, error) {
				return op.Ack{OK: true}, s.Project().FileOp(in)
			}),
		common.Bind(s, common.RouteMeta("create_strategy", "/new_strat", "Create a strategy source file from the template", op.Edit),
			func(_ context.Context, in newStratIn) (op.Ack, error) {
				return op.Ack{OK: true}, s.Project().NewStrategy(in.Folder, in.Name, in.AgentScaffold)
			}),
		common.Bind(s, common.RouteMeta("get_editor_text", "/text", "Read a text file of the editor with its revision digest", op.Read),
			func(_ context.Context, in editorTextIn) (editorTextOut, error) {
				text, err := s.Project().ReadText(in.Path)
				return editorTextOut{Data: text.Data, Digest: text.Digest}, err
			}),
		common.Bind(s, common.RouteMeta("get_editor_texts", "/texts", "Read several text files; missing files are left out", op.Read),
			func(_ context.Context, in editorTextsIn) (editorTextsOut, error) {
				files, err := s.Project().ReadTexts(in.Paths)
				return editorTextsOut{Files: files}, err
			}),
		common.Bind(s, common.RouteMeta("save_editor_text", "/save_text", "Save a text file using the digest it was read with", op.Edit),
			func(_ context.Context, in editorSaveArgs) (editorSaveOut, error) {
				digest, err := s.saveEditorText(in)
				return editorSaveOut{Digest: digest}, err
			}),
		common.Bind(s, common.RouteMeta("list_build_envs", "/build_envs", "List the GOOS/GOARCH pairs the Go toolchain can build for", op.Read),
			func(ctx context.Context, _ struct{}) (buildEnvsOut, error) {
				output, err := exec.CommandContext(ctx, "go", "tool", "dist", "list").Output()
				if err != nil {
					return buildEnvsOut{}, fmt.Errorf("execute command failed: %v", err)
				}
				return buildEnvsOut{Items: strings.Split(strings.TrimSpace(string(output)), "\n")}, nil
			}),
		common.Bind(s, common.RouteMeta("build_project", "/build", "Build the strategy project into a binary", op.Edit),
			func(ctx context.Context, in editorBuildArgs) (buildOut, error) {
				taskID, err := s.buildStrategy(ctx, &in)
				return buildOut{TaskID: taskID}, err
			}),
		common.Bind(s, common.RouteMeta("run_data_tool", "/data_tools", "Start a data download, export, import, purge or correction task", op.Edit),
			func(ctx context.Context, in dataToolsIn) (dataToolsOut, error) {
				result, err := s.startDataTool(ctx, in.args(), nil)
				if err != nil {
					return dataToolsOut{}, err
				}
				switch result.code {
				case 0, http.StatusOK:
				case http.StatusUnauthorized:
					// the plan needs the caller's confirmation: repeat with force
					return dataToolsOut{}, &op.APIError{Code: mcp.CodeConflict, Stage: "confirmation", Field: "force", Reason: result.message}
				default:
					return dataToolsOut{}, &op.APIError{Code: mcp.CodeOfStatus(result.code), Stage: "data_tools", Reason: result.message, Status: result.code}
				}
				if result.task != nil {
					return dataToolsOut{TaskID: &result.task.ID}, nil
				}
				return dataToolsOut{}, nil
			}),
	}
}

// strategyListOut is the strategy catalog with the time-series names and Go sources of the project.
type strategyListOut struct {
	common.StrategyCatalogData
	TimeSeries []string          `json:"time_series"`
	Sources    []editor.FileNode `json:"sources"`
}

// strategyToolOps are the strategy source tools of the research MCP server. They confine paths to the
// strategy project, which the editor routes (any $ / @ data directory alias) do not, so they have no REST route.
func (s *Handlers) strategyToolOps() []op.Op {
	meta := func(name, summary string, level op.Level) op.Meta {
		return op.Meta{Name: name, Summary: summary, Level: level, Idempotent: level == op.Read}
	}
	return []op.Op{
		common.Bind(s, meta("list_strategies", "List registered strategies and Go source paths", op.Read),
			func(ctx context.Context, _ struct{}) (strategyListOut, error) {
				sources, err := s.Project().Tree()
				if err != nil {
					return strategyListOut{}, err
				}
				names, err := availableStrategies(ctx)
				if err != nil {
					return strategyListOut{}, err
				}
				if len(names) == 1 && names[0] == "" {
					names = []string{}
				}
				return strategyListOut{common.StrategyCatalog(), names, slices.DeleteFunc(sources, func(node editor.FileNode) bool {
					return filepath.Ext(node.Path) != ".go"
				})}, nil
			}),
		common.Bind(s, meta("get_strategy_source", "Read Go strategy source and its current revision digest", op.Read),
			func(_ context.Context, in common.McpPathArgs) (editorTextOut, error) {
				path, err := s.McpProjectPath(in.Path, true)
				if err != nil {
					return editorTextOut{}, err
				}
				text, err := s.Project().ReadText(path)
				return editorTextOut{Data: text.Data, Digest: text.Digest}, err
			}),
		common.Bind(s, meta("get_strategy_params", "Inspect declared strategy parameters and factor definition metadata", op.Read),
			func(_ context.Context, in common.McpStrategyArgs) (any, error) {
				out, err := strategy.Describe(in.Name, in.Engine)
				return out, common.WorkspaceError(err)
			}),
		common.Bind(s, meta("save_strategy_source", "Save an existing Go source file using its current digest", op.Edit),
			func(_ context.Context, in common.McpSaveArgs) (map[string]any, error) {
				path, err := s.McpProjectPath(in.Path, true)
				if err != nil {
					return nil, err
				}
				digest, err := s.saveEditorText(editorSaveArgs{Path: path, Content: in.Content, Digest: in.Digest})
				if failure, ok := err.(*editorError); ok {
					code := mcp.CodeInvalidArgument
					if failure.Status == http.StatusConflict {
						code = mcp.CodeConflict
					}
					return nil, &mcp.ToolError{Stage: "save", Field: "digest", Reason: failure.Message, Code: code}
				}
				return map[string]any{"code": 200, "digest": digest}, err
			}),
		common.Bind(s, meta("build", "Build the strategy project using the Web build service", op.Edit),
			func(ctx context.Context, in editorBuildArgs) (map[string]any, error) {
				for field, target := range map[string]string{"os": in.OS, "arch": in.Arch} {
					if target != "" && !common.McpBuildTarget.MatchString(target) {
						return nil, common.McpError("validation", field, "expected a Go build target name")
					}
				}
				if in.Path != "" {
					// Validate the final output name that the build service will use.
					if in.OS == "windows" && !strings.HasSuffix(in.Path, ".exe") {
						in.Path += ".exe"
					}
					path, err := s.McpProjectPath(in.Path, false)
					if err != nil {
						return nil, err
					}
					if in.OS == "windows" && !strings.HasSuffix(path, ".exe") {
						return nil, common.McpError("validation", "path", "expected a Windows build output ending in .exe")
					}
					in.Path = path
				}
				taskID, err := s.buildStrategy(ctx, &in)
				if failure, ok := err.(*editorError); ok && failure.Status == http.StatusBadRequest {
					return nil, &mcp.ToolError{Stage: "build", Reason: failure.Message, Code: mcp.CodeInProgress, Retryable: true, RetryAfterMS: 1000}
				}
				return map[string]any{"code": 200, "task_id": taskID}, err
			}),
	}
}
