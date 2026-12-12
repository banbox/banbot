package dev

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/fsx"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/report"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/gofiber/fiber/v2"
	"gopkg.in/yaml.v3"
)

// bind builds a dev operation from a handler that needs only the server's methods.
func bind[In, Out any](s *DevServer, meta op.Meta, handle func(ctx context.Context, in In) (Out, error)) op.Op {
	return op.Operation[*DevServer, In, Out]{Meta: meta, Handle: func(ctx context.Context, _ *DevServer, in In) (Out, error) {
		return handle(ctx, in)
	}}.Bind(s)
}

// readMeta describes a UI read route that is not an MCP tool.
func readMeta(name, path, summary string) op.Meta {
	return op.Meta{Name: name, Path: path, Summary: summary, Level: op.Read, Idempotent: true, NoMCP: true}
}

// writeMeta describes a UI write route that is not an MCP tool.
func writeMeta(name, path, summary string, level op.Level) op.Meta {
	return op.Meta{Name: name, Method: "POST", Path: path, Summary: summary, Level: level, NoMCP: true}
}

// btTaskRow is one task of the backtest list: the stored columns merged with report metadata.
type btTaskRow = map[string]any

type btListIn struct {
	Mode     string `json:"mode,omitempty" query:"mode" jsonschema:"Task mode, such as backtest"`
	Path     string `json:"path,omitempty" query:"path"`
	Strat    string `json:"strat,omitempty" query:"strat"`
	Period   string `json:"period,omitempty" query:"period"`
	Range    string `json:"range,omitempty" query:"range" jsonschema:"UTC date range such as 20240101-20240201"`
	MinStart int64  `json:"min_start,omitempty" query:"min_start"`
	MaxStart int64  `json:"max_start,omitempty" query:"max_start"`
	Assets   bool   `json:"assets,omitempty" query:"assets" jsonschema:"Include the card equity curves"`
	op.PageIn
}

type btOptionsOut struct {
	Strats  []core.StrVal[int] `json:"strats"`
	Periods []string           `json:"periods"`
	Ranges  []string           `json:"ranges"`
}

type btIDsIn struct {
	IDs []int64 `json:"ids" validate:"max=500"`
}

type btDeleteIn struct {
	IDs    []int64  `json:"ids,omitempty" validate:"max=500"`
	Hashes []string `json:"hashes,omitempty" validate:"max=500"`
}

type btDeleteOut struct {
	Success int `json:"success"`
	Fail    int `json:"fail"`
}

type btNoteIn struct {
	TaskID int64  `json:"task_id" validate:"required,gt=0"`
	Note   string `json:"note" validate:"max=2000"`
}

type btTextOut struct {
	Data string `json:"data"`
}

// btOrdersIn filters, sorts and pages the orders of a backtest. The cursor is an offset into the sorted rows.
type btOrdersIn struct {
	TaskID             int64  `json:"task_id" query:"task_id" validate:"required,gt=0" jsonschema:"Backtest task ID"`
	Symbol             string `json:"symbol,omitempty" query:"symbol"`
	Strategy           string `json:"strategy,omitempty" query:"strategy"`
	EnterTag           string `json:"enter_tag,omitempty" query:"enter_tag"`
	ExitTag            string `json:"exit_tag,omitempty" query:"exit_tag"`
	StartMS            int64  `json:"start_ms,omitempty" query:"start_ms" validate:"min=0"`
	EndMS              int64  `json:"end_ms,omitempty" query:"end_ms" validate:"min=0"`
	SortField          string `json:"sort_field,omitempty" query:"sort_field" validate:"omitempty,oneof=symbol direction leverage enter_at enter_tag enter_price enter_amount exit_at exit_tag exit_price exit_amount profit"`
	SortOrder          string `json:"sort_order,omitempty" query:"sort_order" validate:"omitempty,oneof=asc desc"`
	IncludeResultIndex bool   `json:"include_result_index,omitempty" query:"include_result_index" jsonschema:"Add result_indices: the report directory index of each order"`
	op.PageIn
}

// btOrdersSummaryIn filters the orders a summary covers.
type btOrdersSummaryIn struct {
	TaskID   int64  `json:"task_id" query:"task_id" validate:"required,gt=0" jsonschema:"Backtest task ID"`
	Symbol   string `json:"symbol,omitempty" query:"symbol"`
	Strategy string `json:"strategy,omitempty" query:"strategy"`
	EnterTag string `json:"enter_tag,omitempty" query:"enter_tag"`
	ExitTag  string `json:"exit_tag,omitempty" query:"exit_tag"`
	StartMS  int64  `json:"start_ms,omitempty" query:"start_ms" validate:"min=0"`
	EndMS    int64  `json:"end_ms,omitempty" query:"end_ms" validate:"min=0"`
}

// btOrdersOut is one page of orders; total counts every order that passed the filters.
type btOrdersOut struct {
	Items         []*ormo.InOutOrder `json:"items"`
	Total         int                `json:"total"`
	ResultIndices []int              `json:"result_indices,omitempty"`
	NextCursor    string             `json:"next_cursor,omitempty"`
}

// Next lets the MCP adapter report the continuation cursor.
func (p btOrdersOut) Next() string { return p.NextCursor }

type btStratTextIn struct {
	TaskID int64  `json:"task_id" query:"task_id" validate:"required,gt=0"`
	Path   string `json:"path" query:"path" validate:"required"`
}

type btTaskIDIn struct {
	TaskID int64 `json:"task_id" query:"task_id" validate:"required,gt=0" jsonschema:"Backtest task ID"`
}

type btLifecycleIn struct {
	TaskID  int64 `json:"task_id" query:"task_id" validate:"gt=0"`
	OrderID int64 `json:"order_id" query:"order_id" validate:"gt=0"`
	Result  int   `json:"result,omitempty" query:"result" validate:"min=0"`
}

type btLifecycleOut struct {
	Events    []opt.BacktestLifecycleEvent `json:"events"`
	Truncated bool                         `json:"truncated"`
}

type btLogIn struct {
	TaskID  int64 `json:"task_id" query:"task_id" validate:"required,gt=0"`
	StartMS int64 `json:"start_ms,omitempty" query:"start_ms" validate:"min=0"`
	EndMS   int64 `json:"end_ms,omitempty" query:"end_ms" validate:"min=0"`
	op.PageIn
}

// btLogOut is one page of log text. Pages walk backwards: next_cursor reads the text before it.
type btLogOut struct {
	Data       string `json:"data"`
	Status     string `json:"status"`
	NextCursor string `json:"next_cursor,omitempty"`
}

// btSignalsIn filters and pages the recorded signals and fills of a backtest.
type btSignalsIn struct {
	TaskID    int64  `json:"task_id" query:"task_id" validate:"required,gt=0" jsonschema:"Backtest task ID"`
	Symbol    string `json:"symbol,omitempty" query:"symbol"`
	Timeframe string `json:"timeframe,omitempty" query:"timeframe"`
	StartMS   int64  `json:"start_ms,omitempty" query:"start_ms" validate:"min=0" jsonschema:"Inclusive event timestamp in milliseconds"`
	EndMS     int64  `json:"end_ms,omitempty" query:"end_ms" validate:"min=0" jsonschema:"Exclusive event timestamp in milliseconds"`
	op.PageIn
}

type backtestSignalPage struct {
	Available  bool                       `json:"available"`
	Version    int                        `json:"version,omitempty"`
	Items      []biz.BacktestSignalRecord `json:"items"`
	NextCursor string                     `json:"next_cursor,omitempty"`
}

// Next lets the MCP adapter report the continuation cursor.
func (p backtestSignalPage) Next() string { return p.NextCursor }

type processLogIn struct {
	op.PageIn
}

type runBtIn struct {
	Separate bool              `json:"separate,omitempty"`
	Configs  map[string]string `json:"configs" validate:"required"`
	Paths    []string          `json:"paths,omitempty"`
	DupMode  string            `json:"dupMode,omitempty"`
}

type runBtOut struct {
	ID   int64  `json:"id"`
	Path string `json:"path"`
}

// btReportOps are the backtest report reads and writes of the web UI.
func (s *DevServer) btReportOps() []op.Op {
	return []op.Op{
		bind(s, withPaging(readMeta("list_bt_tasks", "/bt_tasks", "List backtest tasks newest first"), 500, 20), s.listBtTaskPage),
		bind(s, readMeta("get_bt_options", "/bt_options", "List the strategies, periods and date ranges of stored tasks"),
			func(ctx context.Context, _ struct{}) (btOptionsOut, error) { return s.btOptions(ctx) }),
		bind(s, readMeta("get_bt_detail", "/bt_detail", "Read the report detail of one backtest task"),
			func(ctx context.Context, in backtestTaskArgs) (map[string]any, error) {
				return s.backtestSummary(ctx, &in)
			}),
		bind(s, op.Meta{Name: "get_backtest_orders", Path: "/bt_orders", Level: op.Read, Idempotent: true,
			Summary: "Read one page of backtest orders, sorted and filtered. Continue with next_cursor",
			Paging:  &op.Paging{Max: 1000, Default: 20}}, s.btOrderPage),
		bind(s, readMeta("get_bt_order_summary", "/bt_order_summary", "Summarise the backtest orders that pass the filters"), s.btOrderSummary),
		bind(s, readMeta("get_bt_config", "/bt_config", "Read the configuration snapshot of a backtest task"), s.btConfigText),
		bind(s, readMeta("get_bt_strat_tree", "/bt_strat_tree", "List the strategy source files saved with a report"), s.btStratTree),
		bind(s, readMeta("get_bt_strat_text", "/bt_strat_text", "Read one strategy source file saved with a report"), s.btStratText),
		bind(s, readMeta("get_bt_order_lifecycle", "/bt_order_lifecycle", "Read the recorded events of one backtest order"), s.btOrderLifecycle),
		bind(s, withPaging(readMeta("get_bt_logs", "/bt_logs", "Read a page of the backtest log, newest text first"), report.LogPageBytes, 10240), s.btLogPage),
		bind(s, withPaging(readMeta("get_process_logs", "/logs", "Read a page of the developer server's process log, newest text first"), 1<<20, 10240), s.processLogPage),
		bind(s, op.Meta{Name: "get_backtest_signals", Path: "/bt_signals", Level: op.Read, Idempotent: true,
			Summary: "Read a bounded page of backtest signals and fills. Continue with next_cursor even on an empty page",
			Paging:  &op.Paging{Max: report.SignalPageMax, Default: report.SignalPageDefault}}, s.btSignalPage),
		bind(s, writeMeta("update_note", "/update_note", "Set the note of a backtest task", op.Edit),
			func(ctx context.Context, in btNoteIn) (op.Ack, error) {
				return op.Ack{OK: true}, s.handleUpdateNoteCore(updateNoteArgs{TaskID: in.TaskID, Note: in.Note})
			}),
		bind(s, writeMeta("del_bt_reports", "/del_bt_reports", "Delete backtest tasks and their report files", op.Edit),
			func(ctx context.Context, in btDeleteIn) (btDeleteOut, error) {
				return s.delBacktestReportsCore(delBtReportsArgs{IDs: in.IDs, Hashes: in.Hashes})
			}),
		op.Operation[*DevServer, preflightArgs, *BacktestInspection]{
			Meta: op.Meta{Name: "backtest_preflight_ui", Method: "POST", Path: "/backtest_preflight", Level: op.Read, NoMCP: true,
				Summary: "Validate editor YAML and inspect local K-line coverage"},
			Handle: func(ctx context.Context, s *DevServer, in preflightArgs) (*BacktestInspection, error) {
				inspection, err := s.backtestPreflightInspection(ctx, &in)
				switch {
				case errors.Is(err, errPreflightUnavailable):
					return nil, fiber.NewError(fiber.StatusServiceUnavailable, err.Error())
				case err != nil:
					return nil, fiber.NewError(fiber.StatusBadRequest, err.Error())
				}
				return inspection, nil
			},
		}.Bind(s),
		op.Operation[*DevServer, runBtIn, runBtOut]{
			Meta: op.Meta{Name: "run_backtest", Method: "POST", Path: "/run_backtest", Level: op.Run, NoMCP: true,
				Summary: "Queue a backtest from editor YAML"},
			Handle: func(ctx context.Context, s *DevServer, in runBtIn) (runBtOut, error) {
				args := runBacktestArgs{Separate: in.Separate, Configs: in.Configs, Paths: in.Paths, DupMode: in.DupMode}
				resolved, err := s.draftSecrets.Resolve(op.PrincipalSameOrigin(ctx), args.Configs, args.Paths)
				if err != nil {
					return runBtOut{}, httpFailure(err)
				}
				task, err := s.submitBacktest(ctx, &args, nil)
				if err != nil {
					if resolved {
						return runBtOut{}, backtestDraftSubmitError(err)
					}
					return runBtOut{}, err
				}
				return runBtOut{ID: task.ID, Path: task.Path}, nil
			},
		}.Bind(s),
	}
}

// withPaging declares the limit bounds of a list operation.
func withPaging(meta op.Meta, max, def int) op.Meta {
	meta.Paging = &op.Paging{Max: max, Default: def}
	return meta
}

func (s *DevServer) listBtTaskPage(ctx context.Context, in btListIn) (op.Page[btTaskRow], error) {
	maxID, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return op.Page[btTaskRow]{}, err
	}
	rows, err := s.listBacktests(ctx, &backtestListArgs{Mode: in.Mode, Path: in.Path, Strat: in.Strat, Period: in.Period,
		RangeStr: in.Range, MinStart: in.MinStart, MaxStart: in.MaxStart, MaxID: maxID, Limit: int64(in.Limit) + 1, Assets: in.Assets})
	if err != nil {
		return op.Page[btTaskRow]{}, err
	}
	return op.NewPage(rows, in.Limit, func(last btTaskRow) string {
		id, _ := last["id"].(int64)
		return op.IntCursor(id)
	}), nil
}

// backtestListArgs selects the rows of a task list read.
type backtestListArgs struct {
	Mode     string
	Path     string
	Strat    string
	Period   string
	RangeStr string
	MinStart int64
	MaxStart int64
	MaxID    int64
	Limit    int64
	Assets   bool
}

func (s *DevServer) listBacktests(ctx context.Context, args *backtestListArgs) ([]map[string]any, error) {
	rows, err := s.reports().List(ctx, report.ListQuery{Mode: args.Mode, Path: args.Path, Strat: args.Strat, Period: args.Period,
		Range: args.RangeStr, MinStart: args.MinStart, MaxStart: args.MaxStart, MaxID: args.MaxID, Limit: args.Limit, Assets: args.Assets})
	return rows, reportErr(err)
}

type backtestTaskArgs struct {
	TaskID   int64 `query:"task_id" json:"task_id" validate:"required"`
	Research bool  `query:"research" json:"research,omitempty"`
}

func (s *DevServer) backtestSummary(ctx context.Context, args *backtestTaskArgs) (map[string]any, error) {
	out, err := s.reports().Detail(ctx, args.TaskID, args.Research)
	return out, reportErr(err)
}

func orderQuery(in btOrdersSummaryIn) report.OrderQuery {
	return report.OrderQuery{Symbol: in.Symbol, Strategy: in.Strategy, EnterTag: in.EnterTag, ExitTag: in.ExitTag, StartMS: in.StartMS, EndMS: in.EndMS}
}

// btOrderPage reads one page of the orders; the cursor is the offset of the first row.
func (s *DevServer) btOrderPage(ctx context.Context, in btOrdersIn) (btOrdersOut, error) {
	offset, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return btOrdersOut{}, err
	}
	taskID := in.TaskID
	op.SourceFrom(ctx).TaskID = &taskID
	if _, err := s.reports().BacktestTask(ctx, in.TaskID); err != nil {
		return btOrdersOut{}, reportErr(err)
	}
	query := orderQuery(btOrdersSummaryIn{Symbol: in.Symbol, Strategy: in.Strategy, EnterTag: in.EnterTag, ExitTag: in.ExitTag, StartMS: in.StartMS, EndMS: in.EndMS})
	query.SortField, query.Descending = in.SortField, in.SortOrder == "desc"
	page, err := s.reports().Orders(ctx, report.OrdersRequest{TaskID: in.TaskID, Query: query, Offset: int(offset), Limit: in.Limit, Indexed: in.IncludeResultIndex})
	if err != nil {
		return btOrdersOut{}, reportErr(err)
	}
	out := btOrdersOut{Items: page.Items, Total: page.Total, ResultIndices: page.Indices}
	if page.Next > 0 {
		out.NextCursor = op.IntCursor(int64(page.Next))
	}
	return out, nil
}

type btOrderSummaryOut struct {
	Data any `json:"data"`
}

func (s *DevServer) btOrderSummary(ctx context.Context, in btOrdersSummaryIn) (btOrderSummaryOut, error) {
	data, err := s.reports().OrderSummary(ctx, in.TaskID, orderQuery(in))
	return btOrderSummaryOut{Data: data}, reportErr(err)
}

func (s *DevServer) btOptions(ctx context.Context) (btOptionsOut, error) {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return btOptionsOut{}, connErr
	}
	defer conn.Close()
	options, err := qu.GetTaskOptions(ctx)
	if err != nil {
		return btOptionsOut{}, err
	}
	stratMap := make(map[string]int)
	for _, o := range options {
		for _, name := range strings.Split(o.Strats, ",") {
			if name = strings.TrimSpace(name); name != "" {
				stratMap[name]++
			}
		}
	}
	strats := make([]core.StrVal[int], 0, len(stratMap))
	for name, v := range stratMap {
		strats = append(strats, core.StrVal[int]{Str: name, Val: v})
	}
	sort.Slice(strats, func(i, j int) bool { return strats[i].Val > strats[j].Val })
	periodMap := make(map[string]int)
	for _, o := range options {
		for _, p := range strings.Split(o.Periods, ",") {
			if p = strings.TrimSpace(p); p != "" {
				periodMap[p] = utils2.TFToSecs(p)
			}
		}
	}
	periods := make([]string, 0, len(periodMap))
	for p := range periodMap {
		periods = append(periods, p)
	}
	sort.SliceStable(periods, func(i, j int) bool { return periodMap[periods[i]] < periodMap[periods[j]] })
	dateMap := make(map[string]bool)
	for _, o := range options {
		if o.StartAt > 0 && o.StopAt > 0 {
			// The browser sends this string back as a UTC task filter.
			dateMap[fmt.Sprintf("%s-%s", btime.ToDateStr(o.StartAt, "20060102"), btime.ToDateStr(o.StopAt, "20060102"))] = true
		}
	}
	dates := make([]string, 0, len(dateMap))
	for d := range dateMap {
		dates = append(dates, d)
	}
	sort.Strings(dates)
	return btOptionsOut{Strats: strats, Periods: periods, Ranges: dates}, nil
}

func (s *DevServer) btConfigText(ctx context.Context, in btTaskIDIn) (btTextOut, error) {
	text, err := s.reports().ConfigText(ctx, in.TaskID)
	return btTextOut{Data: text}, reportErr(err)
}

// btLogPage reads one page of a backtest log; the cursor is the byte offset the previous page started at.
func (s *DevServer) btLogPage(ctx context.Context, in btLogIn) (btLogOut, error) {
	end, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return btLogOut{}, err
	}
	if in.EndMS > 0 && in.StartMS > in.EndMS {
		return btLogOut{}, op.Invalid("start_ms", "start_ms must not exceed end_ms")
	}
	args := report.LogQuery{End: end, Limit: int64(in.Limit), StartMS: in.StartMS, EndMS: in.EndMS}
	task, err := s.reports().BacktestTask(ctx, in.TaskID)
	if err != nil {
		return btLogOut{}, reportErr(err)
	}
	file, openErr := s.reports().Layout().OpenLog(task, !args.Filtered(), backtestFailureLog)
	if openErr != nil {
		return btLogOut{}, reportErr(openErr)
	}
	if file == nil {
		page := btLogOut{Status: "missing"}
		if !args.Filtered() {
			page.Data = "no logs"
		}
		return page, nil
	}
	defer file.Close()
	var location *time.Location
	if args.Filtered() && len(task.Config) <= 1<<20 {
		var cfg struct {
			DisplayTimezone string `yaml:"display_timezone"`
		}
		if yaml.Unmarshal([]byte(task.Config), &cfg) == nil && cfg.DisplayTimezone != "" && cfg.DisplayTimezone != "Local" {
			location, _ = time.LoadLocation(cfg.DisplayTimezone)
		}
	}
	page, readErr := report.ReadLogPage(file, args, location)
	if readErr != nil {
		return btLogOut{}, fmt.Errorf("read backtest log: %w", readErr)
	}
	out := btLogOut{Data: page.Data, Status: page.Status}
	if page.Start > 0 {
		out.NextCursor = op.IntCursor(page.Start)
	}
	return out, nil
}

func (s *DevServer) processLogPage(_ context.Context, in processLogIn) (btLogOut, error) {
	end, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return btLogOut{}, err
	}
	if s.Data == nil || s.Data.Core == nil || s.Data.Core.LogFile() == "" {
		return btLogOut{}, op.Invalid("log", "no log file")
	}
	data, pos, tailErr := fsx.ReadFileTail(s.Data.Core.LogFile(), int64(in.Limit), end)
	if tailErr != nil {
		return btLogOut{}, tailErr
	}
	out := btLogOut{Data: string(data), Status: "ok"}
	if pos > 0 {
		out.NextCursor = op.IntCursor(pos)
	}
	return out, nil
}

type btTreeOut struct {
	Files []report.FileNode `json:"files"`
}

func (s *DevServer) btStratTree(ctx context.Context, in btTaskIDIn) (btTreeOut, error) {
	files, err := s.reports().StratTree(ctx, in.TaskID)
	return btTreeOut{Files: files}, reportErr(err)
}

func (s *DevServer) btStratText(ctx context.Context, in btStratTextIn) (btTextOut, error) {
	text, err := s.reports().StratText(ctx, in.TaskID, in.Path)
	return btTextOut{Data: text}, reportErr(err)
}

func (s *DevServer) btOrderLifecycle(ctx context.Context, in btLifecycleIn) (btLifecycleOut, error) {
	task, err := s.reports().BacktestTask(ctx, in.TaskID)
	if err != nil {
		return btLifecycleOut{}, reportErr(err)
	}
	events, truncated, err := s.reports().Layout().Lifecycle(ctx, task, in.Result, in.OrderID)
	return btLifecycleOut{Events: events, Truncated: truncated}, reportErr(err)
}

func (s *DevServer) btSignalPage(ctx context.Context, in btSignalsIn) (backtestSignalPage, error) {
	offset, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return backtestSignalPage{}, err
	}
	taskID := in.TaskID
	op.SourceFrom(ctx).TaskID = &taskID
	task, err := s.reports().BacktestTask(ctx, in.TaskID)
	if err != nil {
		return backtestSignalPage{}, reportErr(err)
	}
	page, err := s.reports().Layout().Signals(ctx, task, report.SignalQuery{Symbol: in.Symbol, Timeframe: in.Timeframe,
		StartMS: in.StartMS, EndMS: in.EndMS, Offset: offset, Limit: in.Limit})
	out := backtestSignalPage{Available: page.Available, Version: page.Version, Items: page.Items}
	if page.Next > 0 {
		out.NextCursor = op.IntCursor(page.Next)
	}
	return out, reportErr(err)
}

func (s *DevServer) getFactorTimeline(ctx context.Context, in factorTimelineIn) (report.FactorTimeline, error) {
	task, err := s.reports().BacktestTask(ctx, in.TaskID)
	if err != nil {
		return report.FactorTimeline{}, reportErr(err)
	}
	timeline, err := s.reports().Layout().FactorTimeline(ctx, task, in.Result, in.Offset, in.Line)
	return timeline, reportErr(err)
}
