package backtest

import (
	"context"
	"errors"
	"github.com/banbox/banbot/web/workspace/devapi"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/gofiber/fiber/v2"
)

// btTaskRow is one task of the backtest list: the stored columns merged with report metadata.
type btTaskRow = map[string]any

// The wire shapes live in the report package; paged operations add the transport's paging fields.
type (
	btListIn struct {
		report.ListArgs
		op.PageIn
	}
	btOrdersIn struct {
		report.OrdersArgs
		op.PageIn
	}
	btLogIn struct {
		report.LogArgs
		op.PageIn
	}
	btSignalsIn struct {
		report.SignalsArgs
		op.PageIn
	}
	processLogIn       struct{ op.PageIn }
	btOrdersOut        = report.OrdersOut
	btOrderSummaryOut  = report.SummaryOut
	btLogOut           = report.LogOut
	backtestSignalPage = report.SignalsOut
)

type runBtOut struct {
	ID   int64  `json:"id"`
	Path string `json:"path"`
}

// BtReportOps are the backtest report reads and writes of the web UI.
func (s *Handlers) BtReportOps() []op.Op {
	read := func(name, path, summary string) op.Meta { return devapi.ReadMeta(name, path, summary) }
	return []op.Op{
		devapi.Bind(s, WithPaging(read("list_bt_tasks", "/bt_tasks", "List backtest tasks newest first"), 500, 20),
			func(ctx context.Context, in btListIn) (op.Page[btTaskRow], error) {
				return s.listBtTasks(ctx, in.ListArgs, in.PageIn)
			}),
		devapi.Bind(s, read("get_bt_options", "/bt_options", "List the strategies, periods and date ranges of stored tasks"),
			func(ctx context.Context, _ struct{}) (report.Options, error) { return s.btOptions(ctx) }),
		devapi.Bind(s, read("get_bt_detail", "/bt_detail", "Read the report detail of one backtest task"),
			func(ctx context.Context, in BacktestTaskArgs) (map[string]any, error) {
				return s.BacktestSummary(ctx, &in)
			}),
		devapi.Bind(s, op.Meta{Name: "get_backtest_orders", Path: "/bt_orders", Level: op.Read, Idempotent: true,
			Summary: "Read one page of backtest orders, sorted and filtered. Continue with next_cursor",
			Paging:  &op.Paging{Max: 1000, Default: 20}}, s.btOrderPage),
		devapi.Bind(s, read("get_bt_order_summary", "/bt_order_summary", "Summarise the backtest orders that pass the filters"),
			func(ctx context.Context, in report.FilterArgs) (btOrderSummaryOut, error) {
				data, err := s.Reports().OrderSummary(ctx, in.TaskID, in.Query())
				return btOrderSummaryOut{Data: data}, devapi.ReportErr(err)
			}),
		devapi.Bind(s, read("get_bt_config", "/bt_config", "Read the configuration snapshot of a backtest task"),
			func(ctx context.Context, in report.TaskArgs) (report.TextOut, error) {
				text, err := s.Reports().ConfigText(ctx, in.TaskID)
				return report.TextOut{Data: text}, devapi.ReportErr(err)
			}),
		devapi.Bind(s, read("get_bt_strat_tree", "/bt_strat_tree", "List the strategy source files saved with a report"),
			func(ctx context.Context, in report.TaskArgs) (report.TreeOut, error) {
				files, err := s.Reports().StratTree(ctx, in.TaskID)
				return report.TreeOut{Files: files}, devapi.ReportErr(err)
			}),
		devapi.Bind(s, read("get_bt_strat_text", "/bt_strat_text", "Read one strategy source file saved with a report"),
			func(ctx context.Context, in report.StratTextArgs) (report.TextOut, error) {
				text, err := s.Reports().StratText(ctx, in.TaskID, in.Path)
				return report.TextOut{Data: text}, devapi.ReportErr(err)
			}),
		devapi.Bind(s, read("get_bt_order_lifecycle", "/bt_order_lifecycle", "Read the recorded events of one backtest order"),
			func(ctx context.Context, in report.LifecycleArgs) (report.LifecycleOut, error) {
				events, truncated, err := s.Reports().OrderLifecycle(ctx, in.TaskID, in.Result, in.OrderID)
				return report.LifecycleOut{Events: events, Truncated: truncated}, devapi.ReportErr(err)
			}),
		devapi.Bind(s, WithPaging(read("get_bt_logs", "/bt_logs", "Read a page of the backtest log, newest text first"), report.LogPageBytes, 10240), s.btLogPage),
		devapi.Bind(s, WithPaging(read("get_process_logs", "/logs", "Read a page of the developer server's process log, newest text first"), 1<<20, 10240), s.processLogPage),
		devapi.Bind(s, op.Meta{Name: "get_backtest_signals", Path: "/bt_signals", Level: op.Read, Idempotent: true,
			Summary: "Read a bounded page of backtest signals and fills. Continue with next_cursor even on an empty page",
			Paging:  &op.Paging{Max: report.SignalPageMax, Default: report.SignalPageDefault}}, s.btSignalPage),
		devapi.Bind(s, devapi.WriteMeta("update_note", "/update_note", "Set the note of a backtest task", op.Edit),
			func(ctx context.Context, in report.NoteArgs) (op.Ack, error) {
				return op.Ack{OK: true}, s.setTaskNote(ctx, in.TaskID, in.Note)
			}),
		devapi.Bind(s, devapi.WriteMeta("del_bt_reports", "/del_bt_reports", "Delete backtest tasks and their report files", op.Edit),
			func(ctx context.Context, in report.DeleteArgs) (report.DeleteResult, error) {
				return s.deleteReports(ctx, in.IDs, in.Hashes)
			}),
		op.Operation[*Handlers, PreflightArgs, *common.BacktestInspection]{
			Meta: op.Meta{Name: "backtest_preflight_ui", Method: "POST", Path: "/backtest_preflight", Level: op.Read, NoMCP: true,
				Summary: "Validate editor YAML and inspect local K-line coverage"},
			Handle: func(ctx context.Context, s *Handlers, in PreflightArgs) (*common.BacktestInspection, error) {
				inspection, err := s.BacktestPreflightInspection(ctx, &in)
				switch {
				case errors.Is(err, errPreflightUnavailable):
					return nil, fiber.NewError(fiber.StatusServiceUnavailable, err.Error())
				case err != nil:
					return nil, fiber.NewError(fiber.StatusBadRequest, err.Error())
				}
				return inspection, nil
			},
		}.Bind(s),
		op.Operation[*Handlers, RunBacktestArgs, runBtOut]{
			Meta: op.Meta{Name: "run_backtest", Method: "POST", Path: "/run_backtest", Level: op.Run, NoMCP: true,
				Summary: "Queue a backtest from editor YAML"},
			Handle: func(ctx context.Context, s *Handlers, in RunBacktestArgs) (runBtOut, error) {
				resolved, err := s.DraftSecrets.Resolve(op.PrincipalSameOrigin(ctx), in.Configs, in.Paths)
				if err != nil {
					return runBtOut{}, HttpFailure(err)
				}
				task, err := s.SubmitBacktest(ctx, &in, nil)
				if err != nil && resolved {
					return runBtOut{}, devapi.BacktestDraftSubmitError(err)
				}
				if err != nil {
					return runBtOut{}, err
				}
				return runBtOut{ID: task.ID, Path: task.Path}, nil
			},
		}.Bind(s),
	}
}

// WithPaging declares the limit bounds of a list operation.
func WithPaging(meta op.Meta, max, def int) op.Meta {
	meta.Paging = &op.Paging{Max: max, Default: def}
	return meta
}

// listBtTasks reads one page of backtest tasks newest first; the cursor is the last ID of the previous page.
func (s *Handlers) listBtTasks(ctx context.Context, args report.ListArgs, page op.PageIn) (op.Page[btTaskRow], error) {
	maxID, err := op.ParseIntCursor(page.Cursor)
	if err != nil {
		return op.Page[btTaskRow]{}, err
	}
	rows, err := s.Reports().List(ctx, report.ListQuery{Mode: args.Mode, Path: args.Path, Strat: args.Strat, Period: args.Period,
		Range: args.Range, MinStart: args.MinStart, MaxStart: args.MaxStart, MaxID: maxID, Limit: int64(page.Limit) + 1, Assets: args.Assets})
	return op.NewPage(rows, page.Limit, func(last btTaskRow) string {
		id, _ := last["id"].(int64)
		return op.IntCursor(id)
	}), devapi.ReportErr(err)
}

type BacktestTaskArgs struct {
	TaskID   int64 `query:"task_id" json:"task_id" validate:"required"`
	Research bool  `query:"research" json:"research,omitempty"`
}

func (s *Handlers) BacktestSummary(ctx context.Context, args *BacktestTaskArgs) (map[string]any, error) {
	out, err := s.Reports().Detail(ctx, args.TaskID, args.Research)
	return out, devapi.ReportErr(err)
}

// cursorPage maps the next offset of a service page to its cursor; zero ends the listing.
func cursorPage(next int64) string {
	if next > 0 {
		return op.IntCursor(next)
	}
	return ""
}

// btOrderPage reads one page of the orders; the cursor is the offset of the first row.
func (s *Handlers) btOrderPage(ctx context.Context, in btOrdersIn) (btOrdersOut, error) {
	offset, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return btOrdersOut{}, err
	}
	op.SourceFrom(ctx).TaskID = &in.TaskID
	if _, err := s.Reports().BacktestTask(ctx, in.TaskID); err != nil {
		return btOrdersOut{}, devapi.ReportErr(err)
	}
	page, err := s.Reports().Orders(ctx, report.OrdersRequest{TaskID: in.TaskID, Query: in.SortedQuery(), Offset: int(offset), Limit: in.Limit, Indexed: in.IncludeResultIndex})
	if err != nil {
		return btOrdersOut{}, devapi.ReportErr(err)
	}
	return btOrdersOut{Items: page.Items, Total: page.Total, ResultIndices: page.Indices, NextCursor: cursorPage(int64(page.Next))}, nil
}

func (s *Handlers) btOptions(ctx context.Context) (report.Options, error) {
	return withDB(s, func(qu *ormu.Queries, _ *sqlitex.TrackedDB) (report.Options, error) {
		rows, err := qu.GetTaskOptions(ctx)
		return report.TaskOptions(rows), err
	})
}

func (s *Handlers) deleteReports(ctx context.Context, ids []int64, hashes []string) (report.DeleteResult, error) {
	out, err := withDB(s, func(qu *ormu.Queries, _ *sqlitex.TrackedDB) (report.DeleteResult, error) {
		return report.Delete(ctx, qu, s.Reports().Layout(), ids, hashes, s.Logger())
	})
	return out, devapi.ReportErr(err)
}

func (s *Handlers) setTaskNote(ctx context.Context, id int64, note string) error {
	_, err := withDB(s, func(qu *ormu.Queries, _ *sqlitex.TrackedDB) (struct{}, error) {
		return struct{}{}, report.SetNote(ctx, qu, id, note)
	})
	return err
}

// btLogPage reads one page of a backtest log; the cursor is the byte offset the previous page started at.
func (s *Handlers) btLogPage(ctx context.Context, in btLogIn) (btLogOut, error) {
	end, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return btLogOut{}, err
	}
	page, err := s.Reports().LogPage(ctx, in.TaskID, report.LogQuery{End: end, Limit: int64(in.Limit), StartMS: in.StartMS, EndMS: in.EndMS})
	return btLogOut{Data: page.Data, Status: page.Status, NextCursor: cursorPage(page.Next)}, devapi.ReportErr(err)
}

func (s *Handlers) processLogPage(_ context.Context, in processLogIn) (btLogOut, error) {
	end, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return btLogOut{}, err
	}
	if s.Data == nil || s.Data.Core == nil || s.Data.Core.LogFile() == "" {
		return btLogOut{}, op.Invalid("log", "no log file")
	}
	page, err := report.TailFile(s.Data.Core.LogFile(), int64(in.Limit), end)
	return btLogOut{Data: page.Data, Status: page.Status, NextCursor: cursorPage(page.Next)}, err
}

func (s *Handlers) btSignalPage(ctx context.Context, in btSignalsIn) (backtestSignalPage, error) {
	offset, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return backtestSignalPage{}, err
	}
	op.SourceFrom(ctx).TaskID = &in.TaskID
	page, err := s.Reports().SignalPage(ctx, in.TaskID, report.SignalQuery{Symbol: in.Symbol, Timeframe: in.Timeframe,
		StartMS: in.StartMS, EndMS: in.EndMS, Offset: offset, Limit: in.Limit})
	return backtestSignalPage{Available: page.Available, Version: page.Version, Items: page.Items, NextCursor: cursorPage(page.Next)}, devapi.ReportErr(err)
}
