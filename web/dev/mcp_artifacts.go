package dev

import (
	"context"
	"database/sql"
	"errors"
	"github.com/banbox/banbot/web/workspace/runcfg"
	"os"
	"time"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/artifact"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/banbox/banbot/web/workspace/setup"
	"github.com/google/jsonschema-go/jsonschema"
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
	mcpTaskArgs
	Key string `json:"idempotency_key" validate:"required,max=128" jsonschema:"Caller-chosen key; replaying it returns the first rerun"`
}

type artifactBatchLookupIn struct {
	BatchID string `json:"batch_id" validate:"required,max=128"`
}

type artifactResultIn struct {
	mcpTaskArgs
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

func (s *DevServer) registerArtifactTools(reg *mcp.Registry) { op.MCP(reg, s.artifactOps()...) }

// artifactOps are the MCP tools that queue backtests in bulk and read the sanitized artifacts of finished ones.
func (s *DevServer) artifactOps() []op.Op {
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
				setMCPTaskSource(op.SourceFrom(ctx), task)
				return s.taskViewOut(ctx, task)
			}),
		bindArtifact(s, read("get_backtest_config_snapshot", "Read a sanitized backtest configuration snapshot"),
			func(ctx context.Context, in mcpTaskArgs) (artifact.ConfigView, error) {
				return s.configSnapshot(ctx, in.TaskID, op.SourceFrom(ctx))
			}),
		bindArtifact(s, read("get_backtest_report_snapshot", "Read the sanitized metrics of one backtest report"),
			func(ctx context.Context, in artifactResultIn) (artifact.ReportView, error) {
				return s.reportSnapshot(ctx, in.TaskID, in.Result, op.SourceFrom(ctx))
			}),
		bindArtifact(s, withPaging(read("get_backtest_order_lifecycle", "Read a page of recorded backtest order events"), 500, 128),
			func(ctx context.Context, in artifactOrderIn) (op.Page[opt.BacktestLifecycleEvent], error) {
				offset, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return op.Page[opt.BacktestLifecycleEvent]{}, err
				}
				task, err := s.mcpTask(ctx, in.TaskID, op.SourceFrom(ctx), true)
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
		bindArtifact(s, withPaging(read("get_backtest_factor_timeline", "Read a page of factor decisions and optional selected decision evidence"), report.FactorPageSize, report.FactorPageSize),
			func(ctx context.Context, in btFactorTimelineIn) (factorTimelineOut, error) {
				ctx, cancel := context.WithTimeout(ctx, artifactReadTimeout)
				defer cancel()
				offset, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return factorTimelineOut{}, err
				}
				task, err := s.mcpTask(ctx, in.TaskID, op.SourceFrom(ctx), true)
				if err != nil {
					return factorTimelineOut{}, err
				}
				events, err := store.OpenFactorEvents(task, in.Result)
				if err != nil {
					return factorTimelineOut{}, err
				}
				defer events.Close()
				if events.Events == nil {
					return factorTimelineOut{FactorTimeline: report.FactorTimeline{Decisions: []report.FactorDecision{}, Partial: true}}, nil
				}
				tl, err := report.ReadFactorTimeline(ctx, events.Events, events.Result, int(offset), in.Line, events.SharedPanel)
				if err != nil {
					return factorTimelineOut{}, err
				}
				if in.Line > 0 && len(tl.Decision) == 0 {
					return factorTimelineOut{}, &artifact.Error{Kind: artifact.NotFound, Stage: "artifact", Field: "line", Reason: "factor decision was not found"}
				}
				// Resolved configuration is covered by the separate sanitized snapshot.
				tl.Partial = tl.Partial || events.Incomplete
				return pageFactorTimeline(tl, int(offset), in.Limit), nil
			}),
	}
}

func (s *DevServer) configSnapshot(ctx context.Context, id int64, source *mcp.Source) (artifact.ConfigView, error) {
	task, err := s.mcpTask(ctx, id, source, true)
	if err != nil {
		return artifact.ConfigView{}, err
	}
	return s.artifactStore().ConfigSnapshot(task)
}

func (s *DevServer) reportSnapshot(ctx context.Context, id int64, result int, source *mcp.Source) (artifact.ReportView, error) {
	task, err := s.mcpTask(ctx, id, source, true)
	if err != nil {
		return artifact.ReportView{}, err
	}
	return s.artifactStore().ReportSnapshot(task, result)
}

// The resource templates read the same snapshots as the tools.
func (s *DevServer) mcpBacktestConfigSnapshot(ctx context.Context, id int64, source *mcp.Source) (any, error) {
	view, err := s.configSnapshot(ctx, id, source)
	return view, artifactErr(err)
}

func (s *DevServer) mcpBacktestReportSnapshot(ctx context.Context, id int64, result int, source *mcp.Source) (any, error) {
	view, err := s.reportSnapshot(ctx, id, result, source)
	return view, artifactErr(err)
}

// artifactStore binds the artifact package to this server.
func (s *DevServer) artifactStore() *artifact.Store {
	return &artifact.Store{Deps: artifact.Deps{
		Conn: func() (*ormu.Queries, *orm.TrackedDB, error) {
			queries, conn, err := s.Conn()
			if err != nil {
				return nil, nil, err
			}
			return queries, conn, nil
		},
		BacktestDir: s.BacktestDir,
		TaskDir:     s.taskBaseDir,
		ReportDirs:  s.taskReportDirs,
		Prepare: func(c map[string]string, p []string) (string, []string, error) {
			return runcfg.Prepare(s.parsePath, c, p)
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
			submission, err := newMCPSubmission(mode, key, input)
			if err != nil {
				return nil, err
			}
			return submissionTicket{submission}, nil
		},
		Notify: func(task *ormu.Task) {
			select {
			case s.notify <- task:
			case <-s.ctx.Done():
			}
		},
	}}
}

// submissionTicket exposes the idempotency journal of a submission to the artifact package.
type submissionTicket struct{ *mcpSubmission }

func (t submissionTicket) Begin(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	return t.begin(ctx, db)
}

func (t submissionTicket) Lookup(ctx context.Context, tx *sql.Tx) (*ormu.Task, error) {
	return t.lookup(ctx, tx)
}

func (t submissionTicket) Finish(ctx context.Context, tx *sql.Tx, id int64) error {
	return t.finish(ctx, tx, id)
}

// artifactReadTimeout bounds one artifact page read.
const artifactReadTimeout = 5 * time.Second

// taskViewOut loads the current status view of a task as the tool result.
func (s *DevServer) taskViewOut(ctx context.Context, task *ormu.Task) (map[string]any, error) {
	view, err := s.mcpLoadTaskView(ctx, task)
	if err != nil {
		return nil, err
	}
	out, _ := view.(map[string]any)
	return out, nil
}

// bindArtifact binds an operation whose handler returns artifact errors; they are classified for every entry.
func bindArtifact[In, Out any](s *DevServer, meta op.Meta, handle func(ctx context.Context, in In) (Out, error)) op.Op {
	return bind(s, meta, func(ctx context.Context, in In) (Out, error) {
		out, err := handle(ctx, in)
		return out, artifactErr(err)
	})
}

// artifactErr maps an artifact.Error to the shared API error; other errors pass through.
func artifactErr(err error) error {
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
	return artifactErr(artifact.Ready(task, allowFailed))
}

func (s *DevServer) openArtifactTask(task *ormu.Task) (*os.Root, string, error) {
	root, base, err := s.artifactStore().OpenTask(task)
	return root, base, artifactErr(err)
}

func (s *DevServer) artifactResultDirs(task *ormu.Task, base string) ([]string, error) {
	dirs, err := s.artifactStore().ResultDirs(task, base)
	return dirs, artifactErr(err)
}

func openArtifactDir(root *os.Root, rel string) (*os.Root, error) {
	sub, err := artifact.OpenDir(root, rel)
	return sub, artifactErr(err)
}

// mcpConfigSchema describes the inline backtest YAML fields.
func mcpConfigSchema() *jsonschema.Schema { return setup.ConfigSchema() }
