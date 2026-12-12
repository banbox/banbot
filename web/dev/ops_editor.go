package dev

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/banbox/banbot/utils"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

// apiError converts an editor failure to the shared API error; its HTTP status stays the editor's.
func (e *editorError) apiError() *op.APIError {
	code := mcp.CodeOfStatus(e.status)
	if e.status == http.StatusPreconditionRequired {
		code = mcp.CodeInvalidArgument
	}
	return &op.APIError{Code: code, Stage: "editor", Reason: e.message, Status: e.status}
}

// editorFail turns an editorError into an APIError and leaves other errors alone.
func editorFail(err error) error {
	if failure, ok := err.(*editorError); ok {
		return failure.apiError()
	}
	return err
}

type strategyTreeOut struct {
	Items []FileNode `json:"items"`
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
func (s *DevServer) editorOps() []op.Op {
	return []op.Op{
		op.Operation[*DevServer, struct{}, strategyTreeOut]{
			Meta: op.Meta{Name: "get_strategy_tree", Path: "/strat_tree", Level: op.Read, Idempotent: true,
				Summary: "List the files of the strategy project"},
			Handle: func(_ context.Context, s *DevServer, _ struct{}) (strategyTreeOut, error) {
				nodes, err := s.strategyTree()
				return strategyTreeOut{Items: nodes}, err
			},
		}.Bind(s),
		op.Operation[*DevServer, struct{}, availableStratsOut]{
			Meta: op.Meta{Name: "list_available_strategies", Path: "/available_strats", Level: op.Read, Idempotent: true,
				Summary: "List the time-series strategy names the built binary offers"},
			Handle: func(ctx context.Context, _ *DevServer, _ struct{}) (availableStratsOut, error) {
				names, err := availableStrategies(ctx)
				return availableStratsOut{Strategies: names}, err
			},
		}.Bind(s),
		op.Operation[*DevServer, fileOpArgs, op.Ack]{
			Meta: op.Meta{Name: "edit_project_file", Method: "POST", Path: "/file_op", Level: op.Edit,
				Summary: "Create, rename, move, copy or delete a file or folder of the strategy project"},
			Handle: func(_ context.Context, s *DevServer, in fileOpArgs) (op.Ack, error) {
				return op.Ack{OK: true}, s.handleFileOpCore(in)
			},
		}.Bind(s),
		op.Operation[*DevServer, newStratIn, op.Ack]{
			Meta: op.Meta{Name: "create_strategy", Method: "POST", Path: "/new_strat", Level: op.Edit,
				Summary: "Create a strategy source file from the template"},
			Handle: func(_ context.Context, s *DevServer, in newStratIn) (op.Ack, error) {
				return op.Ack{OK: true}, s.makeNewStrat(in.Folder, in.Name, in.AgentScaffold)
			},
		}.Bind(s),
		op.Operation[*DevServer, editorTextIn, editorTextOut]{
			Meta: op.Meta{Name: "get_editor_text", Path: "/text", Level: op.Read, Idempotent: true,
				Summary: "Read a text file of the editor with its revision digest"},
			Handle: func(_ context.Context, s *DevServer, in editorTextIn) (editorTextOut, error) {
				res, err := s.readEditorText(in.Path)
				if err != nil {
					return editorTextOut{}, err
				}
				return editorTextOut{Data: res["data"].(string), Digest: res["digest"].(string)}, nil
			},
		}.Bind(s),
		op.Operation[*DevServer, editorTextsIn, editorTextsOut]{
			Meta: op.Meta{Name: "get_editor_texts", Path: "/texts", Level: op.Read, Idempotent: true,
				Summary: "Read several text files; missing files are left out"},
			Handle: func(_ context.Context, s *DevServer, in editorTextsIn) (editorTextsOut, error) {
				files := make(map[string]string, len(in.Paths))
				for _, path := range in.Paths {
					real, err := s.parsePath(path)
					if err != nil {
						return editorTextsOut{}, err
					}
					if !utils.Exists(real) {
						continue
					}
					content, readErr := utils.ReadTextFile(real)
					if readErr != nil {
						return editorTextsOut{}, readErr
					}
					files[path] = content
				}
				return editorTextsOut{Files: files}, nil
			},
		}.Bind(s),
		op.Operation[*DevServer, editorSaveArgs, editorSaveOut]{
			Meta: op.Meta{Name: "save_editor_text", Method: "POST", Path: "/save_text", Level: op.Edit,
				Summary: "Save a text file using the digest it was read with"},
			Handle: func(_ context.Context, s *DevServer, in editorSaveArgs) (editorSaveOut, error) {
				res, err := s.writeEditorText(&in)
				if err != nil {
					return editorSaveOut{}, editorFail(err)
				}
				return editorSaveOut{Digest: res["digest"].(string)}, nil
			},
		}.Bind(s),
		op.Operation[*DevServer, struct{}, buildEnvsOut]{
			Meta: op.Meta{Name: "list_build_envs", Path: "/build_envs", Level: op.Read, Idempotent: true,
				Summary: "List the GOOS/GOARCH pairs the Go toolchain can build for"},
			Handle: func(ctx context.Context, _ *DevServer, _ struct{}) (buildEnvsOut, error) {
				output, err := exec.CommandContext(ctx, "go", "tool", "dist", "list").Output()
				if err != nil {
					return buildEnvsOut{}, fmt.Errorf("execute command failed: %v", err)
				}
				return buildEnvsOut{Items: strings.Split(strings.TrimSpace(string(output)), "\n")}, nil
			},
		}.Bind(s),
		op.Operation[*DevServer, editorBuildArgs, buildOut]{
			Meta: op.Meta{Name: "build_project", Method: "POST", Path: "/build", Level: op.Edit,
				Summary: "Build the strategy project into a binary"},
			Handle: func(ctx context.Context, s *DevServer, in editorBuildArgs) (buildOut, error) {
				res, err := s.buildStrategy(ctx, &in)
				if err != nil {
					return buildOut{}, editorFail(err)
				}
				id, _ := res["task_id"].(int64)
				return buildOut{TaskID: id}, nil
			},
		}.Bind(s),
		op.Operation[*DevServer, dataToolsIn, dataToolsOut]{
			Meta: op.Meta{Name: "run_data_tool", Method: "POST", Path: "/data_tools", Level: op.Edit,
				Summary: "Start a data download, export, import, purge or correction task"},
			Handle: func(ctx context.Context, s *DevServer, in dataToolsIn) (dataToolsOut, error) {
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
			},
		}.Bind(s),
	}
}

// strategyListOut is the strategy catalog with the time-series names and Go sources of the project.
type strategyListOut struct {
	strategyCatalogData
	TimeSeries []string   `json:"time_series"`
	Sources    []FileNode `json:"sources"`
}

// strategyToolOps are the strategy source tools of the research MCP server. They confine paths to the
// strategy project, which the editor routes (any $ / @ data directory alias) do not, so they have no REST route.
func (s *DevServer) strategyToolOps() []op.Op {
	return []op.Op{
		op.Operation[*DevServer, struct{}, strategyListOut]{
			Meta: op.Meta{Name: "list_strategies", Level: op.Read, Idempotent: true, Summary: "List registered strategies and Go source paths"},
			Handle: func(ctx context.Context, s *DevServer, _ struct{}) (strategyListOut, error) {
				sources, err := s.strategyTree()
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
				return strategyListOut{strategyCatalog(), names, slices.DeleteFunc(sources, func(node FileNode) bool {
					return filepath.Ext(node.Path) != ".go"
				})}, nil
			},
		}.Bind(s),
		op.Operation[*DevServer, mcpPathArgs, editorTextOut]{
			Meta: op.Meta{Name: "get_strategy_source", Level: op.Read, Idempotent: true, Summary: "Read Go strategy source and its current revision digest"},
			Handle: func(_ context.Context, s *DevServer, in mcpPathArgs) (editorTextOut, error) {
				path, err := s.mcpProjectPath(in.Path, true)
				if err != nil {
					return editorTextOut{}, err
				}
				res, err := s.readEditorText(path)
				if err != nil {
					return editorTextOut{}, err
				}
				return editorTextOut{Data: res["data"].(string), Digest: res["digest"].(string)}, nil
			},
		}.Bind(s),
		op.Operation[*DevServer, mcpStrategyArgs, any]{
			Meta: op.Meta{Name: "get_strategy_params", Level: op.Read, Idempotent: true, Summary: "Inspect declared strategy parameters and factor definition metadata"},
			Handle: func(_ context.Context, _ *DevServer, in mcpStrategyArgs) (any, error) {
				return strategyParams(in)
			},
		}.Bind(s),
		op.Operation[*DevServer, mcpSaveArgs, any]{
			Meta: op.Meta{Name: "save_strategy_source", Level: op.Edit, Summary: "Save an existing Go source file using its current digest"},
			Handle: func(_ context.Context, s *DevServer, in mcpSaveArgs) (any, error) {
				path, err := s.mcpProjectPath(in.Path, true)
				if err != nil {
					return nil, err
				}
				result, err := s.writeEditorText(&editorSaveArgs{Path: path, Content: in.Content, Digest: in.Digest})
				if failure, ok := err.(*editorError); ok {
					code := mcp.CodeInvalidArgument
					if failure.status == http.StatusConflict {
						code = mcp.CodeConflict
					}
					return nil, &mcp.ToolError{Stage: "save", Field: "digest", Reason: failure.message, Code: code}
				}
				return result, err
			},
		}.Bind(s),
		op.Operation[*DevServer, editorBuildArgs, any]{
			Meta: op.Meta{Name: "build", Level: op.Edit, Summary: "Build the strategy project using the Web build service"},
			Handle: func(ctx context.Context, s *DevServer, in editorBuildArgs) (any, error) {
				for field, target := range map[string]string{"os": in.OS, "arch": in.Arch} {
					if target != "" && !mcpBuildTarget.MatchString(target) {
						return nil, mcpError("validation", field, "expected a Go build target name")
					}
				}
				if in.Path != "" {
					// Validate the final output name that the build service will use.
					if in.OS == "windows" && !strings.HasSuffix(in.Path, ".exe") {
						in.Path += ".exe"
					}
					path, err := s.mcpProjectPath(in.Path, false)
					if err != nil {
						return nil, err
					}
					if in.OS == "windows" && !strings.HasSuffix(path, ".exe") {
						return nil, mcpError("validation", "path", "expected a Windows build output ending in .exe")
					}
					in.Path = path
				}
				result, err := s.buildStrategy(ctx, &in)
				if failure, ok := err.(*editorError); ok && failure.status == http.StatusBadRequest {
					return nil, &mcp.ToolError{Stage: "build", Reason: failure.message, Code: mcp.CodeInProgress, Retryable: true, RetryAfterMS: 1000}
				}
				return result, err
			},
		}.Bind(s),
	}
}
