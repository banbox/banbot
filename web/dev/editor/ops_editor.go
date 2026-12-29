package editor

import (
	"context"
	"github.com/banbox/banbot/strat/migrate"
	"github.com/banbox/banbot/web/workspace/devapi"
	"net/http"

	ddata "github.com/banbox/banbot/web/dev/data"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/editor"
	"github.com/banbox/banbot/web/workspace/strategy"
)

// EditorOps are the strategy editor, build and data maintenance operations under /api/dev.
func (s *Handlers) EditorOps() []op.Op {
	return []op.Op{
		devapi.Bind(s, devapi.RouteMeta("get_strategy_tree", "/strat_tree", "List the files of the strategy project", op.Read), s.Project().TreeOf),
		devapi.Bind(s, devapi.RouteMeta("list_available_strategies", "/available_strats", "List the time-series strategy names the built binary offers", op.Read),
			func(ctx context.Context, _ struct{}) (editor.StrategiesOut, error) {
				names, err := ddata.AvailableStrategies(ctx)
				return editor.StrategiesOut{Strategies: names}, err
			}),
		devapi.Bind(s, devapi.RouteMeta("edit_project_file", "/file_op", "Create, rename, move, copy or delete a file or folder of the strategy project", op.Edit),
			func(_ context.Context, in editor.FileOp) (op.Ack, error) {
				return op.Ack{OK: true}, s.Project().FileOp(in)
			}),
		devapi.Bind(s, devapi.RouteMeta("create_strategy", "/new_strat", "Create a strategy source file from the template", op.Edit),
			func(_ context.Context, in editor.NewStrategyIn) (op.Ack, error) {
				return op.Ack{OK: true}, s.Project().NewStrategy(in.Folder, in.Name, in.AgentScaffold)
			}),
		devapi.Bind(s, devapi.RouteMeta("get_editor_text", "/text", "Read a text file of the editor with its revision digest", op.Read), s.Project().ReadOne),
		devapi.Bind(s, devapi.RouteMeta("get_editor_texts", "/texts", "Read several text files; missing files are left out", op.Read), s.Project().ReadMany),
		devapi.Bind(s, devapi.RouteMeta("save_editor_text", "/save_text", "Save a text file using the digest it was read with", op.Edit),
			func(_ context.Context, in editor.Save) (editor.SaveOut, error) {
				digest, err := s.saveEditorText(in, s.Project().WriteText)
				return editor.SaveOut{Digest: digest}, err
			}),
		devapi.Bind(s, devapi.RouteMeta("list_build_envs", "/build_envs", "List the GOOS/GOARCH pairs the Go toolchain can build for", op.Read), editor.Envs),
		devapi.Bind(s, devapi.RouteMeta("build_project", "/build", "Build the strategy project into a binary", op.Edit),
			func(ctx context.Context, in editor.BuildIn) (editor.BuildOut, error) {
				taskID, err := s.buildStrategy(ctx, &in)
				return editor.BuildOut{TaskID: taskID}, err
			}),
		s.data.RunDataToolOp(),
	}
}

// strategyToolOps are the strategy source tools of the research MCP server. They confine paths to the
// strategy project, which the editor routes (any $ / @ data directory alias) do not, so they have no REST route.
func (s *Handlers) strategyToolOps() []op.Op {
	meta := func(name, summary string, level op.Level) op.Meta {
		return op.Meta{Name: name, Summary: summary, Level: level, Idempotent: level == op.Read}
	}
	return []op.Op{
		devapi.Bind(s, meta("list_strategies", "List registered strategies and Go source paths", op.Read),
			func(ctx context.Context, _ struct{}) (strategy.ListOut, error) {
				sources, err := s.Project().Tree()
				if err != nil {
					return strategy.ListOut{}, err
				}
				names, err := ddata.AvailableStrategies(ctx)
				return strategy.List(sources, names), err
			}),
		devapi.Bind(s, meta("get_strategy_source", "Read Go strategy source and its current revision digest", op.Read),
			func(_ context.Context, in devapi.McpPathArgs) (editor.Text, error) {
				text, err := s.Project().ReadSource(in.Path)
				return text, devapi.WorkspaceError(err)
			}),
		devapi.Bind(s, meta("migrate_strategy_source", "Preview the automatic migration of an old-API Go strategy source to the current API; nothing is written", op.Read),
			func(_ context.Context, in devapi.McpPathArgs) (MigratePreview, error) {
				text, err := s.Project().ReadSource(in.Path)
				if err != nil {
					return MigratePreview{}, devapi.WorkspaceError(err)
				}
				return previewMigration(in.Path, text)
			}),
		devapi.Bind(s, meta("get_strategy_params", "Inspect declared strategy parameters and factor definition metadata", op.Read),
			func(ctx context.Context, in devapi.McpStrategyArgs) (any, error) {
				out, err := strategy.Describe(ctx, in.Name, in.Engine)
				return out, devapi.WorkspaceError(err)
			}),
		devapi.Bind(s, meta("save_strategy_source", "Save an existing Go source file using its current digest", op.Edit),
			func(_ context.Context, in devapi.McpSaveArgs) (map[string]any, error) {
				digest, err := s.saveEditorText(editor.Save{Path: in.Path, Content: in.Content, Digest: in.Digest}, s.Project().SaveSource)
				if failure, ok := err.(*editorError); ok {
					code := mcp.CodeInvalidArgument
					if failure.Status == http.StatusConflict {
						code = mcp.CodeConflict
					}
					return nil, &mcp.ToolError{Stage: "save", Field: "digest", Reason: failure.Message, Code: code}
				}
				return map[string]any{"code": 200, "digest": digest}, devapi.WorkspaceError(err)
			}),
		devapi.Bind(s, meta("build", "Build the strategy project using the Web build service", op.Edit),
			func(ctx context.Context, in editor.BuildIn) (map[string]any, error) {
				path, err := s.Project().ToolBuildPath(in.OS, in.Arch, in.Path)
				if err != nil {
					return nil, devapi.WorkspaceError(err)
				}
				in.Path = path
				taskID, err := s.buildStrategy(ctx, &in)
				if failure, ok := err.(*editorError); ok && failure.Status == http.StatusBadRequest {
					return nil, &mcp.ToolError{Stage: "build", Reason: failure.Message, Code: mcp.CodeInProgress, Retryable: true, RetryAfterMS: 1000}
				}
				return map[string]any{"code": 200, "task_id": taskID}, err
			}),
	}
}

// MigratePreview is the result of migrate_strategy_source: the migrated source and the sites the migrator
// rewrote, could not rewrite (skipped: fix by hand) or wants reviewed. Line is that of the original file,
// NewLine that of Source. Digest is the revision of the file that was read; send it with save_strategy_source.
type MigratePreview struct {
	Changed bool           `json:"changed"`
	Source  string         `json:"source,omitempty" jsonschema:"Migrated source; empty when nothing changed"`
	Digest  string         `json:"digest" jsonschema:"Digest of the file as read, for save_strategy_source"`
	Applied []migrate.Item `json:"applied"`
	Skipped []migrate.Item `json:"skipped"`
	Review  []migrate.Item `json:"review"`
}

func previewMigration(path string, text editor.Text) (MigratePreview, error) {
	out, res, err := migrate.MigrateSource(path, []byte(text.Data))
	if err != nil {
		return MigratePreview{}, &mcp.ToolError{Stage: "migrate", Field: "path", Reason: err.Error(), Code: mcp.CodeInvalidArgument}
	}
	prev := MigratePreview{Changed: res.Changed, Digest: text.Digest, Applied: res.Applied, Skipped: res.Skipped, Review: res.Review}
	if res.Changed {
		prev.Source = string(out)
	}
	return prev, nil
}
