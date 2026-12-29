// Package btops serves the backtest operations of the Web UI and the MCP tools over the workspace report
// and artifact services; the hosting server supplies its state through Host.
package btops

import (
	"context"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/artifact"
	"github.com/banbox/banbot/web/workspace/confirm"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/editor"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/banbox/banbot/web/workspace/setup"
	"io"
	"path/filepath"
	"strings"
	"time"

	"github.com/banbox/banbot/opt/repro"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

// Host is what the report operations take from the hosting server.
type Host struct {
	Service func() *report.Service
	// Conn opens the task database; the caller closes the connection.
	Conn    func() (*ormu.Queries, *sqlitex.TrackedDB, error)
	Logger  func() *zap.Logger
	LogFile func() string
	// Secrets lists the credential values of the running configuration, masked in every log page. A venue or
	// notification client may quote one in an error message.
	Secrets func() []string
	DataDir func() string
	// ParsePath resolves a "$", "@" or project relative path; RootDir is the project root.
	ParsePath func(string) (string, error)
	RootDir   func() (string, error)
	// RedactDraft replaces the credentials of a configuration handed to the editor by placeholders that a later
	// submission of the edited text restores.
	RedactDraft func(raw []byte) ([]byte, error)
	// Store reads and queues the artifacts of backtests.
	Store *artifact.Store
	// Task loads a backtest task for an MCP tool and stamps the source; View renders its status.
	Task   func(ctx context.Context, id int64, source *mcp.Source) (*ormu.Task, error)
	View   func(ctx context.Context, task *ormu.Task) (map[string]any, error)
	Writes *mcp.Idempotency
	// Confirms holds the pending approvals of the destructive tools.
	Confirms *confirm.Store
}

// WithDB runs f with a task database connection that is closed afterwards.
func WithDB[T any](conn func() (*ormu.Queries, *sqlitex.TrackedDB, error), f func(*ormu.Queries, *sqlitex.TrackedDB) (T, error)) (T, error) {
	qu, db, err := conn()
	if err != nil {
		var zero T
		return zero, err
	}
	defer db.Close()
	return f(qu, db)
}

// WithPaging declares the limit bounds of a list operation.
func WithPaging(meta op.Meta, max, def int) op.Meta {
	meta.Paging = &op.Paging{Max: max, Default: def}
	return meta
}

// CursorPage maps the next offset of a service page to its cursor; zero ends the listing.
func CursorPage(next int64) string {
	if next > 0 {
		return op.IntCursor(next)
	}
	return ""
}

// TaskRow is one task of the backtest list: the stored columns merged with report metadata.
type TaskRow = map[string]any

type (
	listIn struct {
		report.ListArgs
		op.PageIn
	}
	ordersIn struct {
		report.OrdersArgs
		op.PageIn
	}
	logIn struct {
		report.LogArgs
		op.PageIn
	}
	signalsIn struct {
		report.SignalsArgs
		op.PageIn
	}
	processLogIn struct{ op.PageIn }
	snapshotIn   struct {
		TaskID int64 `json:"task_id" query:"task_id" validate:"required,gt=0"`
		Config bool  `json:"config,omitempty" query:"config" jsonschema:"Include the configuration snapshot"`
	}
	batchIn struct {
		BatchID string `json:"batch_id" query:"batch_id" validate:"required"`
	}
	batchOut struct {
		IDs []int64 `json:"ids"`
	}
	compareIn struct {
		IDs string `json:"ids" query:"ids" validate:"required" jsonschema:"Comma separated backtest task IDs, 2 to 8"`
	}
	htmlIn struct {
		TaskID int64  `json:"task_id" query:"task_id" validate:"required,gt=0"`
		Type   string `json:"type" query:"type" validate:"required,oneof=assets enters"`
		// Timezone converts the chart's time labels for display; empty keeps the stored page.
		Timezone string `json:"timezone,omitempty" query:"timezone" validate:"max=64"`
	}
	downloadIn struct {
		Path string `json:"path" query:"path" validate:"required"`
	}
	compareAssetsIn struct {
		IDs      string `json:"ids" query:"ids"`
		Timezone string `json:"timezone,omitempty" query:"timezone" validate:"max=64"`
	}
)

// TaskIn names one backtest task.
type TaskIn struct {
	TaskID int64 `json:"task_id" query:"task_id" validate:"gt=0"`
}

// DetailArgs names the report detail of one task.
type DetailArgs struct {
	TaskID   int64 `query:"task_id" json:"task_id" validate:"required"`
	Research bool  `query:"research" json:"research,omitempty"`
}

// DeterminismArgs names two completed backtests to compare.
type DeterminismArgs struct {
	LeftTaskID  int64 `json:"left_task_id" query:"left_task_id" validate:"gt=0" jsonschema:"Left completed backtest task ID"`
	RightTaskID int64 `json:"right_task_id" query:"right_task_id" validate:"gt=0" jsonschema:"Right completed backtest task ID"`
}

// FactorTimelineIn pages the factor decisions of a backtest; Line selects one decision for inspection.
type FactorTimelineIn struct {
	TaskID int64 `json:"task_id" query:"task_id" validate:"required,gt=0"`
	Result int   `json:"result,omitempty" query:"result" validate:"min=0" jsonschema:"Zero-based result index"`
	Line   int   `json:"line,omitempty" query:"line" validate:"min=0" jsonschema:"Decision line from the timeline to inspect"`
	op.PageIn
}

// FactorTimelineOut is one page of factor decisions; next_cursor continues it.
type FactorTimelineOut struct {
	report.FactorTimeline
	NextCursor string `json:"next_cursor,omitempty"`
}

// Next lets the MCP adapter report the continuation cursor.
func (o FactorTimelineOut) Next() string { return o.NextCursor }

// PageFactorTimeline cuts a timeline read at offset down to limit decisions and derives the cursor.
func PageFactorTimeline(tl report.FactorTimeline, offset, limit int) FactorTimelineOut {
	tl, next := tl.Page(offset, limit)
	return FactorTimelineOut{FactorTimeline: tl, NextCursor: CursorPage(int64(next))}
}

// Detail reads the report detail of a task.
func (h Host) Detail(ctx context.Context, in DetailArgs) (map[string]any, error) {
	out, err := h.Service().Detail(ctx, in.TaskID, in.Research)
	return out, devapi.ReportErr(err)
}

// Determinism compares two completed backtests.
func (h Host) Determinism(ctx context.Context, in DeterminismArgs) (repro.Comparison, error) {
	if in.LeftTaskID == in.RightTaskID {
		return repro.Comparison{}, fiber.NewError(fiber.StatusBadRequest, "expected two distinct positive backtest task IDs")
	}
	out, err := h.Service().Determinism(ctx, in.LeftTaskID, in.RightTaskID)
	return out, devapi.ReportErr(err)
}

// Compare compares the metrics of 2 to 8 backtests.
func (h Host) Compare(ctx context.Context, ids []int64) (*report.Comparison, error) {
	out, err := h.Service().Compare(ctx, ids)
	return out, devapi.ReportErr(err)
}

// SetNote stores the note of a task.
func (h Host) SetNote(ctx context.Context, id int64, note string) error {
	_, err := WithDB(h.Conn, func(qu *ormu.Queries, _ *sqlitex.TrackedDB) (struct{}, error) {
		return struct{}{}, report.SetNote(ctx, qu, id, note)
	})
	return err
}

// DeleteReports deletes tasks and their report directories.
func (h Host) DeleteReports(ctx context.Context, ids []int64, hashes []string) (report.DeleteResult, error) {
	out, err := WithDB(h.Conn, func(qu *ormu.Queries, _ *sqlitex.TrackedDB) (report.DeleteResult, error) {
		return report.Delete(ctx, qu, h.Service().Layout(), ids, hashes, h.Logger())
	})
	return out, devapi.ReportErr(err)
}

// ListTasks reads one page of backtest tasks. Newest first, the cursor is the last ID of the previous page; with
// args.Sort the rows come best first by that metric and the cursor is the number of rows already read.
func (h Host) ListTasks(ctx context.Context, args report.ListArgs, page op.PageIn) (op.Page[TaskRow], error) {
	cursor, err := op.ParseIntCursor(page.Cursor)
	if err != nil {
		return op.Page[TaskRow]{}, err
	}
	if !ormu.ValidTaskSort(args.Sort) {
		return op.Page[TaskRow]{}, op.Invalid("sort", "sort must be steady, sharpe or profit")
	}
	query := report.ListQuery{Mode: args.Mode, Path: args.Path, Strat: args.Strat, Period: args.Period,
		Range: args.Range, MinStart: args.MinStart, MaxStart: args.MaxStart, Limit: int64(page.Limit) + 1, Assets: args.Assets}
	if args.Sort == "" {
		query.MaxID = cursor
	} else {
		query.Sort, query.Offset = args.Sort, max(cursor, 0)
	}
	rows, err := h.Service().List(ctx, query)
	return op.NewPage(rows, page.Limit, func(last TaskRow) string {
		if args.Sort != "" {
			return op.IntCursor(query.Offset + int64(page.Limit))
		}
		id, _ := last["id"].(int64)
		return op.IntCursor(id)
	}), devapi.ReportErr(err)
}

// FactorTimelinePage reads one page of the factor decisions of a backtest.
func (h Host) FactorTimelinePage(ctx context.Context, in FactorTimelineIn) (FactorTimelineOut, error) {
	offset, err := op.ParseOffsetCursor(in.Cursor)
	if err != nil {
		return FactorTimelineOut{}, err
	}
	tl, err := h.Service().FactorTimeline(ctx, in.TaskID, in.Result, offset, in.Line)
	if err != nil {
		return FactorTimelineOut{}, devapi.ReportErr(err)
	}
	return PageFactorTimeline(tl, offset, in.Limit), nil
}

// UIOps are the report reads and writes of the web UI, the report pages and the file downloads.
func (h Host) UIOps() []op.Op {
	r, w := devapi.ReadMeta, devapi.WriteMeta
	return []op.Op{
		devapi.Pure(WithPaging(r("list_bt_tasks", "/bt_tasks", "List backtest tasks newest first, or best first by a metric with sort"), 500, 20),
			func(ctx context.Context, in listIn) (op.Page[TaskRow], error) {
				return h.ListTasks(ctx, in.ListArgs, in.PageIn)
			}),
		devapi.Pure(r("get_bt_options", "/bt_options", "List the strategies, periods and date ranges of stored tasks"),
			func(ctx context.Context, _ struct{}) (report.Options, error) {
				return WithDB(h.Conn, func(qu *ormu.Queries, _ *sqlitex.TrackedDB) (report.Options, error) {
					rows, err := qu.GetTaskOptions(ctx)
					return report.TaskOptions(rows), err
				})
			}),
		devapi.Pure(r("get_bt_detail", "/bt_detail", "Read the report detail of one backtest task"), h.Detail),
		devapi.Pure(op.Meta{Name: "get_backtest_orders", Path: "/bt_orders", Level: op.Read, Idempotent: true,
			Summary: "Read one page of backtest orders, sorted and filtered. Continue with next_cursor",
			Paging:  &op.Paging{Max: 1000, Default: 20}}, h.orderPage),
		devapi.Pure(r("get_bt_order_summary", "/bt_order_summary", "Summarise the backtest orders that pass the filters"),
			func(ctx context.Context, in report.FilterArgs) (report.SummaryOut, error) {
				data, err := h.Service().OrderSummary(ctx, in.TaskID, in.Query())
				return report.SummaryOut{Data: data}, devapi.ReportErr(err)
			}),
		devapi.Pure(r("get_bt_config", "/bt_config", "Read the configuration snapshot of a backtest task"),
			func(ctx context.Context, in report.TaskArgs) (report.TextOut, error) {
				text, err := h.Service().ConfigText(ctx, in.TaskID)
				// reports stored by an earlier build may still hold credentials
				return report.TextOut{Data: config.RedactConfigText(text)}, devapi.ReportErr(err)
			}),
		devapi.Pure(r("get_bt_strat_tree", "/bt_strat_tree", "List the strategy source files saved with a report"),
			func(ctx context.Context, in report.TaskArgs) (report.TreeOut, error) {
				files, err := h.Service().StratTree(ctx, in.TaskID)
				return report.TreeOut{Files: files}, devapi.ReportErr(err)
			}),
		devapi.Pure(r("get_bt_strat_text", "/bt_strat_text", "Read one strategy source file saved with a report"),
			func(ctx context.Context, in report.StratTextArgs) (report.TextOut, error) {
				text, err := h.Service().StratText(ctx, in.TaskID, in.Path)
				return report.TextOut{Data: text}, devapi.ReportErr(err)
			}),
		devapi.Pure(r("get_bt_order_lifecycle", "/bt_order_lifecycle", "Read the recorded events of one backtest order"),
			func(ctx context.Context, in report.LifecycleArgs) (report.LifecycleOut, error) {
				events, truncated, err := h.Service().OrderLifecycle(ctx, in.TaskID, in.Result, in.OrderID)
				return report.LifecycleOut{Events: events, Truncated: truncated}, devapi.ReportErr(err)
			}),
		devapi.Pure(WithPaging(r("get_bt_logs", "/bt_logs", "Read a page of the backtest log, newest text first"), report.LogPageBytes, 10240), h.logPage),
		devapi.Pure(WithPaging(r("get_process_logs", "/logs", "Read a page of the developer server's process log, newest text first"), 1<<20, 10240), h.processLogPage),
		devapi.Pure(op.Meta{Name: "get_backtest_signals", Path: "/bt_signals", Level: op.Read, Idempotent: true,
			Summary: "Read a bounded page of backtest signals and fills. Continue with next_cursor even on an empty page",
			Paging:  &op.Paging{Max: report.SignalPageMax, Default: report.SignalPageDefault}}, h.signalPage),
		devapi.Pure(w("update_note", "/update_note", "Set the note of a backtest task", op.Edit),
			func(ctx context.Context, in report.NoteArgs) (op.Ack, error) {
				return op.Ack{OK: true}, h.SetNote(ctx, in.TaskID, in.Note)
			}),
		devapi.Pure(w("del_bt_reports", "/del_bt_reports", "Delete backtest tasks and their report files", op.Edit),
			func(ctx context.Context, in report.DeleteArgs) (report.DeleteResult, error) {
				return h.DeleteReports(ctx, in.IDs, in.Hashes)
			}),
		devapi.Pure(r("get_backtest_snapshot", "/backtest_snapshot", "Read the state and optionally the configuration snapshot of a backtest"),
			func(ctx context.Context, in snapshotIn) (map[string]any, error) {
				task, snapshot, err := h.Service().Snapshot(ctx, in.TaskID, in.Config)
				if err != nil {
					return nil, devapi.ReportErr(err)
				}
				data := fiber.Map{"id": task.ID, "status": task.Status, "progress": task.Progress, "separate": report.Separate(task)}
				if in.Config {
					draft, err := h.RedactDraft([]byte(snapshot))
					if err != nil {
						return nil, devapi.ReportErr(err)
					}
					data["config"] = string(draft)
				}
				return data, nil
			}),
		devapi.Pure(r("get_backtest_batch_ui", "/backtest_batch", "Find the task IDs of a backtest batch"),
			func(ctx context.Context, in batchIn) (batchOut, error) {
				ids, err := WithDB(h.Conn, func(_ *ormu.Queries, db *sqlitex.TrackedDB) ([]int64, error) {
					return report.BatchTaskIDs(ctx, db, in.BatchID)
				})
				return batchOut{IDs: ids}, err
			}),
		devapi.Pure(r("compare_metrics", "/compare_metrics", "Compare the inputs and metrics of backtests"),
			func(ctx context.Context, in compareIn) (*report.Comparison, error) {
				ids, err := report.ParseCompareIDs(in.IDs)
				if err != nil {
					return nil, devapi.ReportErr(err)
				}
				return h.Compare(ctx, ids)
			}),
		devapi.Pure(r("get_bt_factor_timeline", "/bt_factor_timeline", "Read a page of factor decisions of a backtest"), h.FactorTimelinePage),
		devapi.Pure(r("compare_backtest_results_ui", "/compare_backtest_results", "Compare two backtest results for determinism"), h.Determinism),
		devapi.Pure(r("get_bt_research_curve", "/bt_research_curve", "Read the equity curve of a research backtest"),
			func(ctx context.Context, in TaskIn) (*report.Curve, error) {
				curve, err := h.Service().Curve(ctx, in.TaskID)
				return curve, devapi.ReportErr(err)
			}),
	}
}

// FileOps are the report pages and file downloads; they answer with a stream, not JSON.
func (h Host) FileOps() []op.Op {
	r := devapi.ReadMeta
	return []op.Op{
		devapi.Pure(r("get_bt_html", "/bt_html", "Serve the assets or enters page of a backtest report"),
			func(ctx context.Context, in htmlIn) (op.Reply, error) {
				if in.Timezone != "" {
					zone, err := chartZone(in.Timezone)
					if err != nil {
						return nil, err
					}
					content, err := h.Service().HTMLInZone(ctx, in.TaskID, in.Type, zone)
					if err != nil {
						return nil, devapi.ReportErr(err)
					}
					return op.Document{ContentType: fiber.MIMETextHTML, Body: content}, nil
				}
				file, err := h.Service().OpenHTML(ctx, in.TaskID, in.Type)
				if err != nil {
					return nil, devapi.ReportErr(err)
				}
				return op.Stream{ContentType: fiber.MIMETextHTML, Body: file}, nil
			}),
		devapi.Pure(r("download_file", "/download", "Send one file below the data directory (or the root directory for plain paths) as an attachment"), h.download),
		devapi.Pure(r("get_compare_assets", "/compare_assets", "Serve the assets pages of 2 to 8 backtests merged into one page"),
			func(ctx context.Context, in compareAssetsIn) (op.Reply, error) {
				ids, err := report.ParseCompareIDs(in.IDs)
				if err != nil {
					return nil, devapi.ReportErr(err)
				}
				content, err := h.Service().MergedAssets(ctx, ids)
				if err != nil {
					return nil, devapi.ReportErr(err)
				}
				if in.Timezone != "" {
					zone, err := chartZone(in.Timezone)
					if err != nil {
						return nil, err
					}
					content = report.RelabelTimes(content, time.UTC, zone)
				}
				return op.Document{ContentType: fiber.MIMETextHTML, Body: content}, nil
			}),
	}
}

func chartZone(name string) (*time.Location, error) {
	zone, err := time.LoadLocation(name)
	if err != nil {
		return nil, devapi.WorkspaceError(fail.New(400, "unknown timezone"))
	}
	return zone, nil
}

func (h Host) download(_ context.Context, in downloadIn) (op.Reply, error) {
	absPath, err := h.ParsePath(in.Path)
	if err != nil {
		return nil, err
	}
	baseDir := h.DataDir()
	if !strings.HasPrefix(in.Path, "$") && !strings.HasPrefix(in.Path, "@") {
		if baseDir, err = h.RootDir(); err != nil {
			return nil, err
		}
	}
	if baseDir, err = filepath.Abs(baseDir); err != nil {
		return nil, err
	}
	rel, err := filepath.Rel(baseDir, absPath)
	if err != nil {
		return nil, fiber.ErrNotFound
	}
	file, err := report.OpenWorkspaceFile(baseDir, rel)
	if err != nil {
		return nil, fiber.ErrNotFound
	}
	var body io.ReadCloser = file
	if editor.IsConfigFile(rel) {
		// a downloaded configuration is a copy to read or share: its credentials are redacted
		content, err := io.ReadAll(io.LimitReader(file, setup.FileLimit))
		_ = file.Close()
		if err != nil {
			return nil, err
		}
		body = io.NopCloser(strings.NewReader(config.RedactConfigText(string(content))))
	}
	return op.Stream{ContentType: fiber.MIMEOctetStream, Filename: filepath.Base(rel), Body: body}, nil
}

// orderPage reads one page of the orders; the cursor is the offset of the first row.
func (h Host) orderPage(ctx context.Context, in ordersIn) (report.OrdersOut, error) {
	offset, err := op.ParseOffsetCursor(in.Cursor)
	if err != nil {
		return report.OrdersOut{}, err
	}
	op.SourceFrom(ctx).TaskID = &in.TaskID
	svc := h.Service()
	if _, err := svc.BacktestTask(ctx, in.TaskID); err != nil {
		return report.OrdersOut{}, devapi.ReportErr(err)
	}
	page, err := svc.Orders(ctx, report.OrdersRequest{TaskID: in.TaskID, Query: in.SortedQuery(), Offset: offset, Limit: in.Limit, Indexed: in.IncludeResultIndex})
	if err != nil {
		return report.OrdersOut{}, devapi.ReportErr(err)
	}
	return report.OrdersOut{Items: page.Items, Total: page.Total, ResultIndices: page.Indices, NextCursor: CursorPage(int64(page.Next))}, nil
}

// logPage reads one page of a backtest log; the cursor is the byte offset the previous page started at.
func (h Host) logPage(ctx context.Context, in logIn) (report.LogOut, error) {
	end, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return report.LogOut{}, err
	}
	page, err := h.Service().LogPage(ctx, in.TaskID, report.LogQuery{End: end, Limit: int64(in.Limit), StartMS: in.StartMS, EndMS: in.EndMS})
	return report.LogOut{Data: h.scrubLog(page.Data), Status: page.Status, NextCursor: CursorPage(page.Next)}, devapi.ReportErr(err)
}

func (h Host) processLogPage(_ context.Context, in processLogIn) (report.LogOut, error) {
	end, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return report.LogOut{}, err
	}
	file := h.LogFile()
	if file == "" {
		return report.LogOut{}, op.Invalid("log", "no log file")
	}
	page, err := report.TailFile(file, int64(in.Limit), end)
	return report.LogOut{Data: h.scrubLog(page.Data), Status: page.Status, NextCursor: CursorPage(page.Next)}, err
}

// scrubLog masks credentials in a page of log text, as the live dashboard does.
func (h Host) scrubLog(text string) string {
	var secrets []string
	if h.Secrets != nil {
		secrets = h.Secrets()
	}
	return config.Scrub(text, secrets)
}

func (h Host) signalPage(ctx context.Context, in signalsIn) (report.SignalsOut, error) {
	offset, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return report.SignalsOut{}, err
	}
	op.SourceFrom(ctx).TaskID = &in.TaskID
	page, err := h.Service().SignalPage(ctx, in.TaskID, report.SignalQuery{Symbol: in.Symbol, Timeframe: in.Timeframe,
		StartMS: in.StartMS, EndMS: in.EndMS, Offset: offset, Limit: in.Limit})
	return report.SignalsOut{Available: page.Available, Version: page.Version, Items: page.Items, NextCursor: CursorPage(page.Next)}, devapi.ReportErr(err)
}
