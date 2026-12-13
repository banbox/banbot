package backtest

import (
	"context"
	"database/sql"
	"errors"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/artifact"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/banbox/banbot/web/workspace/runcfg"
	"github.com/banbox/banbot/web/workspace/setup"
	"github.com/google/jsonschema-go/jsonschema"
	"os"
	"time"
)

// Aliases for the artifact bounds that other tools of this package read.
const (
	artifactConfigLimit = artifact.ConfigLimit
	artifactJSONLimit   = artifact.JSONLimit
)

type artifactBatchIn struct {
	Key  string         `json:"idempotency_key" validate:"required,max=128" jsonschema:"Caller-chosen key; replaying it with the same arguments returns the first receipt"`
	Runs []artifact.Run `json:"runs" validate:"required,min=1,max=64,dive" jsonschema:"1 to 64 inline backtest configurations"`
}

type artifactGridIn struct {
	artifact.Run
	Key  string               `json:"idempotency_key" validate:"required,max=128" jsonschema:"Caller-chosen key; replaying it with the same arguments returns the first receipt"`
	Grid map[string][]float64 `json:"grid" validate:"required,min=1,max=64,dive,min=1,max=64" jsonschema:"Time-series policy parameters with up to 64 combinations"`
}

type artifactRerunIn struct {
	common.McpTaskArgs
	Key string `json:"idempotency_key" validate:"required,max=128" jsonschema:"Caller-chosen key; replaying it returns the first rerun"`
}

type artifactBatchLookupIn struct {
	BatchID string `json:"batch_id" validate:"required,max=128"`
}

type artifactResultIn struct {
	common.McpTaskArgs
	Result int `json:"result,omitempty" validate:"min=0" jsonschema:"Zero-based result index"`
}

type artifactOrderIn struct {
	artifactResultIn
	OrderID int64 `json:"order_id" validate:"required,gt=0"`
	op.PageIn
}

// factorTimelineOut is one page of factor decisions; next_cursor continues it.
type factorTimelineOut struct {
	report.FactorTimeline
	NextCursor string `json:"next_cursor,omitempty"`
}

func (o factorTimelineOut) Next() string { return o.NextCursor }

// pageFactorTimeline cuts a timeline read at offset down to limit decisions and derives the cursor.
func pageFactorTimeline(tl report.FactorTimeline, offset, limit int) factorTimelineOut {
	if limit > 0 && len(tl.Decisions) > limit {
		tl.Decisions, tl.More = tl.Decisions[:limit], true
	}
	out := factorTimelineOut{FactorTimeline: tl}
	if tl.More {
		out.NextCursor = op.IntCursor(int64(offset + len(tl.Decisions)))
	}
	return out
}

func (s *Handlers) RegisterArtifactTools(reg *mcp.Registry) { op.MCP(reg, s.artifactOps()...) }

// artifactOps are the MCP tools that queue backtests in bulk and read the sanitized artifacts of finished ones.
func (s *Handlers) artifactOps() []op.Op {
	store := s.artifactStore()
	run := func(name, summary string) op.Meta {
		return op.Meta{Name: name, Summary: summary, Level: op.Run, Idempotent: true}
	}
	read := func(name, summary string) op.Meta {
		return op.Meta{Name: name, Summary: summary, Level: op.Read, Idempotent: true}
	}
	return []op.Op{
		bindArtifact(s, run("submit_backtest_batch", "Queue up to 64 backtests atomically from inline YAML"),
			func(ctx context.Context, in artifactBatchIn) (artifact.Receipt, error) {
				return store.SubmitBatch(ctx, "backtest_batch", in.Key, in.Runs, nil)
			}),
		bindArtifact(s, run("submit_backtest_grid", "Queue a time-series parameter grid of up to 64 backtests"),
			func(ctx context.Context, in artifactGridIn) (artifact.Receipt, error) {
				return store.SubmitBatch(ctx, "backtest_grid", in.Key, []artifact.Run{in.Run}, in.Grid)
			}),
		bindArtifact(s, read("get_backtest_batch", "Find persistent task IDs in a backtest batch"),
			func(ctx context.Context, in artifactBatchLookupIn) (artifact.Receipt, error) {
				return store.ReadBatch(ctx, in.BatchID)
			}),
		bindArtifact(s, run("rerun_backtest", "Queue a new backtest from a saved configuration snapshot"),
			func(ctx context.Context, in artifactRerunIn) (map[string]any, error) {
				task, err := store.Rerun(ctx, in.Key, in.TaskID)
				if err != nil {
					return nil, err
				}
				common.SetMCPTaskSource(op.SourceFrom(ctx), task)
				return s.taskViewOut(ctx, task)
			}),
		bindArtifact(s, read("get_backtest_config_snapshot", "Read a sanitized backtest configuration snapshot"),
			func(ctx context.Context, in common.McpTaskArgs) (artifact.ConfigView, error) {
				return s.configSnapshot(ctx, in.TaskID, op.SourceFrom(ctx))
			}),
		bindArtifact(s, read("get_backtest_report_snapshot", "Read the sanitized metrics of one backtest report"),
			func(ctx context.Context, in artifactResultIn) (artifact.ReportView, error) {
				return s.reportSnapshot(ctx, in.TaskID, in.Result, op.SourceFrom(ctx))
			}),
		bindArtifact(s, WithPaging(read("get_backtest_order_lifecycle", "Read a page of recorded backtest order events"), 500, 128),
			func(ctx context.Context, in artifactOrderIn) (op.Page[opt.BacktestLifecycleEvent], error) {
				offset, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return op.Page[opt.BacktestLifecycleEvent]{}, err
				}
				task, err := s.McpTask(ctx, in.TaskID, op.SourceFrom(ctx), true)
				if err != nil {
					return op.Page[opt.BacktestLifecycleEvent]{}, err
				}
				events, more, err := store.OrderEvents(ctx, task, in.Result, in.OrderID, int(offset), in.Limit)
				if err != nil {
					return op.Page[opt.BacktestLifecycleEvent]{}, err
				}
				page := op.Page[opt.BacktestLifecycleEvent]{Items: events}
				if more {
					page.NextCursor = op.IntCursor(offset + int64(len(events)))
				}
				return page, nil
			}),
		bindArtifact(s, WithPaging(read("get_backtest_factor_timeline", "Read a page of factor decisions and optional selected decision evidence"), report.FactorPageSize, report.FactorPageSize),
			func(ctx context.Context, in btFactorTimelineIn) (factorTimelineOut, error) {
				ctx, cancel := context.WithTimeout(ctx, artifactReadTimeout)
				defer cancel()
				offset, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return factorTimelineOut{}, err
				}
				task, err := s.McpTask(ctx, in.TaskID, op.SourceFrom(ctx), true)
				if err != nil {
					return factorTimelineOut{}, err
				}
				tl, err := store.FactorTimeline(ctx, task, in.Result, int(offset), in.Line)
				if err != nil {
					return factorTimelineOut{}, err
				}
				return pageFactorTimeline(tl, int(offset), in.Limit), nil
			}),
	}
}

func (s *Handlers) configSnapshot(ctx context.Context, id int64, source *mcp.Source) (artifact.ConfigView, error) {
	task, err := s.McpTask(ctx, id, source, true)
	if err != nil {
		return artifact.ConfigView{}, err
	}
	return s.artifactStore().ConfigSnapshot(task)
}

func (s *Handlers) reportSnapshot(ctx context.Context, id int64, result int, source *mcp.Source) (artifact.ReportView, error) {
	task, err := s.McpTask(ctx, id, source, true)
	if err != nil {
		return artifact.ReportView{}, err
	}
	return s.artifactStore().ReportSnapshot(task, result)
}

// The resource templates read the same snapshots as the tools.
func (s *Handlers) McpBacktestConfigSnapshot(ctx context.Context, id int64, source *mcp.Source) (any, error) {
	view, err := s.configSnapshot(ctx, id, source)
	return view, ArtifactErr(err)
}

func (s *Handlers) McpBacktestReportSnapshot(ctx context.Context, id int64, result int, source *mcp.Source) (any, error) {
	view, err := s.reportSnapshot(ctx, id, result, source)
	return view, ArtifactErr(err)
}

// artifactStore binds the artifact package to this server.
func (s *Handlers) artifactStore() *artifact.Store {
	return &artifact.Store{Deps: artifact.Deps{
		Conn: func() (*ormu.Queries, *sqlitex.TrackedDB, error) {
			queries, conn, err := s.Conn()
			if err != nil {
				return nil, nil, err
			}
			return queries, conn, nil
		},
		BacktestDir: s.BacktestDir,
		TaskDir:     s.TaskBaseDir,
		ReportDirs:  s.TaskReportDirs,
		Prepare: func(c map[string]string, p []string) (string, []string, error) {
			return runcfg.Prepare(s.ProjectPath, c, p)
		},
		Load: func(files []string) (artifact.Loaded, error) {
			spec, cfg, raw, err := s.loadBacktestRunSpec(files)
			if err != nil {
				return artifact.Loaded{}, err
			}
			return artifact.Loaded{Raw: raw, Cfg: cfg, Args: func(path string, separate bool) string {
				return report.BacktestArgs(spec, path, separate)
			}}, nil
		},
		NewTicket: func(mode, key string, input any) (artifact.Ticket, error) {
			submission, err := common.NewMCPSubmission(mode, key, input)
			if err != nil {
				return nil, err
			}
			return submissionTicket{submission}, nil
		},
		Notify: func(task *ormu.Task) {
			select {
			case s.Notify <- task:
			case <-s.Ctx.Done():
			}
		},
	}}
}

// submissionTicket exposes the idempotency journal of a submission to the artifact package.
type submissionTicket struct{ *common.McpSubmission }

func (t submissionTicket) Begin(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	return t.Begin(ctx, db)
}

func (t submissionTicket) Lookup(ctx context.Context, tx *sql.Tx) (*ormu.Task, error) {
	return t.Lookup(ctx, tx)
}

func (t submissionTicket) Finish(ctx context.Context, tx *sql.Tx, id int64) error {
	return t.Finish(ctx, tx, id)
}

// artifactReadTimeout bounds one artifact page read.
const artifactReadTimeout = 5 * time.Second

// taskViewOut loads the current status view of a task as the tool result.
func (s *Handlers) taskViewOut(ctx context.Context, task *ormu.Task) (map[string]any, error) {
	view, err := s.mcpLoadTaskView(ctx, task)
	if err != nil {
		return nil, err
	}
	out, _ := view.(map[string]any)
	return out, nil
}

// bindArtifact binds an operation whose handler returns artifact errors; they are classified for every entry.
func bindArtifact[In, Out any](s *Handlers, meta op.Meta, handle func(ctx context.Context, in In) (Out, error)) op.Op {
	return common.Bind(s, meta, func(ctx context.Context, in In) (Out, error) {
		out, err := handle(ctx, in)
		return out, ArtifactErr(err)
	})
}

// ArtifactErr maps an artifact.Error to the shared API error; other errors pass through.
func ArtifactErr(err error) error {
	var failure *artifact.Error
	if !errors.As(err, &failure) {
		return err
	}
	out := &mcp.ToolError{Stage: failure.Stage, Field: failure.Field, Reason: failure.Reason}
	switch failure.Kind {
	case artifact.Invalid:
		out.Code = mcp.CodeInvalidArgument
	case artifact.NotFound:
		out.Code = mcp.CodeNotFound
	case artifact.Forbidden:
		out.Code = mcp.CodeForbidden
	case artifact.Conflict:
		out.Code = mcp.CodeConflict
	case artifact.Unavailable:
		out.Code = mcp.CodeUnavailable
	case artifact.InProgress:
		out.Code, out.Retryable, out.RetryAfterMS = mcp.CodeInProgress, true, 1000
	default:
		out.Code = mcp.CodeInternal
	}
	return out
}

func artifactReady(task *ormu.Task, allowFailed bool) error {
	return ArtifactErr(artifact.Ready(task, allowFailed))
}

func (s *Handlers) openArtifactTask(task *ormu.Task) (*os.Root, string, error) {
	root, base, err := s.artifactStore().OpenTask(task)
	return root, base, ArtifactErr(err)
}

func (s *Handlers) artifactResultDirs(task *ormu.Task, base string) ([]string, error) {
	dirs, err := s.artifactStore().ResultDirs(task, base)
	return dirs, ArtifactErr(err)
}

func openArtifactDir(root *os.Root, rel string) (*os.Root, error) {
	sub, err := artifact.OpenDir(root, rel)
	return sub, ArtifactErr(err)
}

// McpConfigSchema describes the inline backtest YAML fields.
func McpConfigSchema() *jsonschema.Schema { return setup.ConfigSchema() }
