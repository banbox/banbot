package btops

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/artifact"
	"github.com/banbox/banbot/web/workspace/confirm"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/report"
	tasks "github.com/banbox/banbot/web/workspace/task"
)

// artifactReadTimeout bounds one artifact page read.
const artifactReadTimeout = 5 * time.Second

type (
	artifactOrderIn struct {
		artifact.OrderArgs
		op.PageIn
	}
	mcpListIn struct {
		report.MCPListArgs
		op.PageIn
	}
	mcpSearchIn struct {
		report.MCPLogArgs
		op.PageIn
	}
)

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

// Idempotent runs a write once per key and returns the first result on a replay.
func Idempotent[T any](h Host, tool, key string, args any, run func() (T, error)) (T, error) {
	value, err := h.Writes.Do(tool, key, args, func() (any, error) { return run() })
	out, _ := value.(T)
	return out, err
}

// ConfigSnapshot reads the sanitized configuration snapshot of a backtest.
func (h Host) ConfigSnapshot(ctx context.Context, id int64, source *mcp.Source) (artifact.ConfigView, error) {
	task, err := h.Task(ctx, id, source)
	if err != nil {
		return artifact.ConfigView{}, err
	}
	return h.Store.ConfigSnapshot(task)
}

// ReportSnapshot reads the sanitized metrics of one backtest report.
func (h Host) ReportSnapshot(ctx context.Context, id int64, result int, source *mcp.Source) (artifact.ReportView, error) {
	task, err := h.Task(ctx, id, source)
	if err != nil {
		return artifact.ReportView{}, err
	}
	return h.Store.ReportSnapshot(task, result)
}

// MCPOps are the MCP tools that queue backtests in bulk, read sanitized artifacts and logs of finished ones,
// and annotate or delete them.
func (h Host) MCPOps() []op.Op {
	store := h.Store
	run := func(name, summary string) op.Meta {
		return op.Meta{Name: name, Summary: summary, Level: op.Run, Idempotent: true}
	}
	read := func(name, summary string) op.Meta {
		return op.Meta{Name: name, Summary: summary, Level: op.Read, Idempotent: true}
	}
	return []op.Op{
		bindArtifact(run("submit_backtest_batch", "Queue up to 64 backtests atomically from inline YAML"),
			func(ctx context.Context, in artifact.BatchArgs) (artifact.Receipt, error) {
				return store.SubmitBatch(ctx, "backtest_batch", in.Key, in.Runs, nil)
			}),
		bindArtifact(run("submit_backtest_grid", "Queue a time-series parameter grid of up to 64 backtests"),
			func(ctx context.Context, in artifact.GridArgs) (artifact.Receipt, error) {
				return store.SubmitBatch(ctx, "backtest_grid", in.Key, []artifact.Run{in.Run}, in.Grid)
			}),
		bindArtifact(read("get_backtest_batch", "Find persistent task IDs in a backtest batch"),
			func(ctx context.Context, in artifact.BatchLookupArgs) (artifact.Receipt, error) {
				return store.ReadBatch(ctx, in.BatchID)
			}),
		bindArtifact(run("rerun_backtest", "Queue a new backtest from a saved configuration snapshot; the database settings come from the workspace"),
			func(ctx context.Context, in artifact.RerunArgs) (map[string]any, error) {
				task, err := store.Rerun(ctx, in.Key, in.TaskID)
				if err != nil {
					return nil, err
				}
				devapi.SetMCPTaskSource(op.SourceFrom(ctx), task)
				return h.View(ctx, task)
			}),
		bindArtifact(read("get_backtest_config_snapshot", "Read a sanitized backtest configuration snapshot"),
			func(ctx context.Context, in report.PersistentTask) (artifact.ConfigView, error) {
				return h.ConfigSnapshot(ctx, in.TaskID, op.SourceFrom(ctx))
			}),
		bindArtifact(read("get_backtest_report_snapshot", "Read one backtest report in a few KB: headline metrics, distortion warnings and the run card (robustness figures). Start here"),
			func(ctx context.Context, in artifact.ResultArgs) (artifact.ReportView, error) {
				return h.ReportSnapshot(ctx, in.TaskID, in.Result, op.SourceFrom(ctx))
			}),
		bindArtifact(WithPaging(read("get_backtest_order_lifecycle", "Read a page of recorded backtest order events"), 500, 128),
			func(ctx context.Context, in artifactOrderIn) (op.Page[opt.BacktestLifecycleEvent], error) {
				offset, err := op.ParseOffsetCursor(in.Cursor)
				if err != nil {
					return op.Page[opt.BacktestLifecycleEvent]{}, err
				}
				task, err := h.Task(ctx, in.TaskID, op.SourceFrom(ctx))
				if err != nil {
					return op.Page[opt.BacktestLifecycleEvent]{}, err
				}
				events, more, err := store.OrderEvents(ctx, task, in.Result, in.OrderID, offset, in.Limit)
				page := op.Page[opt.BacktestLifecycleEvent]{Items: events}
				if more {
					page.NextCursor = op.IntCursor(int64(offset + len(events)))
				}
				return page, err
			}),
		bindArtifact(WithPaging(read("get_backtest_factor_timeline", "Read a page of factor decisions and optional selected decision evidence"), report.FactorPageSize, report.FactorPageSize),
			func(ctx context.Context, in FactorTimelineIn) (FactorTimelineOut, error) {
				ctx, cancel := context.WithTimeout(ctx, artifactReadTimeout)
				defer cancel()
				offset, err := op.ParseOffsetCursor(in.Cursor)
				if err != nil {
					return FactorTimelineOut{}, err
				}
				task, err := h.Task(ctx, in.TaskID, op.SourceFrom(ctx))
				if err != nil {
					return FactorTimelineOut{}, err
				}
				tl, err := store.FactorTimeline(ctx, task, in.Result, offset, in.Line)
				if err != nil {
					return FactorTimelineOut{}, err
				}
				return PageFactorTimeline(tl, offset, in.Limit), nil
			}),
		devapi.Pure(WithPaging(devapi.McpMeta("list_backtests", "List backtest tasks newest first, or best first by a metric with sort", op.Read), 100, 20),
			func(ctx context.Context, in mcpListIn) (op.Page[TaskRow], error) {
				page, err := h.ListTasks(ctx, report.ListArgs{Mode: "backtest", Strat: in.Strategy, Period: in.Period, Sort: in.Sort}, in.PageIn)
				for _, task := range page.Items {
					devapi.OmitMCPTaskInternals(task)
				}
				return page, err
			}),
		devapi.Pure(devapi.McpMeta("get_backtest_summary", "Read the report of a backtest task: metrics, distortion warnings and run card, about 10 KB by default. include adds large sections: equity (equity and return series, can exceed 300 KB), groups (breakdown tables, about 30 KB), symbols, all (can exceed 500 KB). Orders are paged by get_backtest_orders", op.Read),
			func(ctx context.Context, in summaryIn) (map[string]any, error) {
				task, err := h.Task(ctx, in.TaskID, op.SourceFrom(ctx))
				if err == nil {
					err = ArtifactErr(artifact.SummaryReady(task))
				}
				if err != nil {
					return nil, err
				}
				out, err := h.Detail(ctx, DetailArgs{TaskID: in.TaskID})
				if err != nil {
					return nil, err
				}
				out["task"] = devapi.McpTaskView(task)
				delete(out, "path")
				return out, compactSummary(out, in.Include)
			}),
		devapi.Pure(WithPaging(devapi.McpMeta("search_backtest_logs", "Search a bounded page of backtest log lines with a literal substring; limit is the byte window scanned per page", op.Read), 32768, 8192),
			func(ctx context.Context, in mcpSearchIn) (op.Page[string], error) {
				task, err := h.Task(ctx, in.TaskID, op.SourceFrom(ctx))
				if err != nil {
					return op.Page[string]{}, err
				}
				before, err := op.ParseIntCursor(in.Cursor)
				if err != nil {
					return op.Page[string]{}, err
				}
				lines, next, err := h.Service().SearchLog(task, in.Query, before, int64(in.Limit))
				for i, line := range lines {
					lines[i] = h.scrubLog(line)
				}
				return op.Page[string]{Items: lines, NextCursor: CursorPage(next)}, err
			}),
		devapi.Pure(devapi.McpMeta("update_bt_note", "Set the free-text note of a backtest task. Use it to record why a run matters; it changes only the note", op.Edit),
			func(ctx context.Context, in report.MCPNoteArgs) (op.Ack, error) {
				if _, err := h.Task(ctx, in.TaskID, op.SourceFrom(ctx)); err != nil {
					return op.Ack{}, err
				}
				return Idempotent(h, "update_bt_note", in.Key, in, func() (op.Ack, error) {
					return op.Ack{OK: true}, devapi.FiberToolError(h.SetNote(ctx, in.TaskID, in.Note))
				})
			}),
		devapi.Pure(devapi.McpMeta("delete_bt_reports", "Delete finished backtest tasks and their report files. Irreversible: the first call returns a confirmation the user approves in the Web UI (confirm_url); then repeat the identical call with confirm_id", op.Edit), h.deleteReports),
	}
}

// bindArtifact binds an operation whose handler returns artifact errors; they are classified for every entry.
func bindArtifact[In, Out any](meta op.Meta, handle func(ctx context.Context, in In) (Out, error)) op.Op {
	return devapi.Pure(meta, func(ctx context.Context, in In) (Out, error) {
		out, err := handle(ctx, in)
		return out, ArtifactErr(err)
	})
}

// Prompt is the reply part of a destructive tool call that did not run.
func Prompt(p *confirm.Prompt, action string) report.ConfirmOut {
	return report.ConfirmOut{ConfirmationRequired: true, Next: p.Next, Action: action,
		ConfirmID: p.ID, ConfirmURL: p.URL, ExpiresAtMS: p.ExpiresAtMS, Preview: p.Preview}
}

func (h Host) deleteReports(ctx context.Context, in report.MCPDeleteArgs) (report.DeleteReportsOut, error) {
	var targets []report.DeleteTarget
	describe := func() (map[string]any, any, error) {
		targets = make([]report.DeleteTarget, 0, len(in.TaskIDs))
		shown := make([]map[string]any, 0, len(in.TaskIDs))
		state := make([]any, 0, len(in.TaskIDs))
		for _, id := range in.TaskIDs {
			task, err := h.Task(ctx, id, &mcp.Source{})
			if err != nil {
				return nil, nil, err
			}
			stage, terminal := tasks.Lifecycle(task.Status)
			if !terminal {
				return nil, nil, &mcp.ToolError{Code: mcp.CodeConflict, Stage: "validation", Field: "task_ids",
					Reason: "task " + strconv.FormatInt(id, 10) + " is " + stage + "; cancel it first"}
			}
			target := report.DeleteTarget{TaskID: id, Stage: stage, Note: fail.Bounded(task.Note)}
			targets = append(targets, target)
			shown = append(shown, map[string]any{"task_id": id, "status": stage, "strategies": fail.Bounded(task.Strats),
				"periods": fail.Bounded(task.Periods), "pairs": fail.Bounded(task.Pairs), "note": target.Note})
			state = append(state, []any{id, stage, task.CreateAt, task.Path})
		}
		return map[string]any{"data_dir": h.DataDir(), "reports": shown}, state, nil
	}
	keyed := in
	keyed.Confirm, keyed.ConfirmID = false, ""
	call := confirm.Call{Tool: "delete_bt_reports", Args: keyed, Confirm: in.Confirm, ID: in.ConfirmID, Describe: describe}
	prompt, err := h.Confirms.Ask(ctx, call)
	if err != nil {
		return report.DeleteReportsOut{}, err
	}
	if prompt != nil {
		return report.DeleteReportsOut{ConfirmOut: Prompt(prompt, "delete_bt_reports"), Targets: targets}, nil
	}
	return Idempotent(h, "delete_bt_reports", in.Key, keyed, func() (report.DeleteReportsOut, error) {
		if err := h.Confirms.Run(ctx, call); err != nil {
			return report.DeleteReportsOut{}, err
		}
		out, err := h.DeleteReports(ctx, in.TaskIDs, nil)
		if err != nil {
			return report.DeleteReportsOut{}, devapi.FiberToolError(err)
		}
		return report.DeleteReportsOut{Success: out.Success, Fail: out.Fail}, nil
	})
}

// ConfigResource and ReportResource serve the resource templates over the same snapshots as the tools.
func (h Host) ConfigResource(ctx context.Context, id int64, source *mcp.Source) (any, error) {
	view, err := h.ConfigSnapshot(ctx, id, source)
	return view, ArtifactErr(err)
}

func (h Host) ReportResource(ctx context.Context, id int64, result int, source *mcp.Source) (any, error) {
	view, err := h.ReportSnapshot(ctx, id, result, source)
	return view, ArtifactErr(err)
}
