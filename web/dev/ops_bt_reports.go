package dev

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/banbox/banbot/fsx"
	"github.com/banbox/banbot/textx"
	"github.com/banbox/banbot/web/workspace/report"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/op"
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
	Events    any  `json:"events"`
	Truncated bool `json:"truncated"`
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
		bind(s, readMeta("list_bt_orders", "/bt_orders", "Read a page of backtest orders or their summary"),
			func(ctx context.Context, in backtestOrderArgs) (map[string]any, error) {
				return s.backtestOrders(ctx, &in)
			}),
		bind(s, readMeta("get_bt_config", "/bt_config", "Read the configuration snapshot of a backtest task"), s.btConfigText),
		bind(s, readMeta("get_bt_strat_tree", "/bt_strat_tree", "List the strategy source files saved with a report"), s.btStratTree),
		bind(s, readMeta("get_bt_strat_text", "/bt_strat_text", "Read one strategy source file saved with a report"), s.btStratText),
		bind(s, readMeta("get_bt_order_lifecycle", "/bt_order_lifecycle", "Read the recorded events of one backtest order"), s.btOrderLifecycle),
		bind(s, withPaging(readMeta("get_bt_logs", "/bt_logs", "Read a page of the backtest log, newest text first"), report.LogPageBytes, 10240), s.btLogPage),
		bind(s, withPaging(readMeta("get_process_logs", "/logs", "Read a page of the developer server's process log, newest text first"), 1<<20, 10240), s.processLogPage),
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
				resolved, err := s.draftSecrets.resolve(op.PrincipalSameOrigin(ctx), args.Configs, args.Paths)
				if err != nil {
					return runBtOut{}, err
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

func (s *DevServer) btConfigText(_ context.Context, in btTaskIDIn) (btTextOut, error) {
	btPath, err := s.getBtPath(in.TaskID)
	if err != nil {
		return btTextOut{}, fmt.Errorf("get backtest path failed: %v", err)
	}
	configPath := filepath.Join(btPath, "config.yml")
	if !fsx.Exists(configPath) {
		if btPath, err = s.getBtReportPath(in.TaskID, "config.yml"); err != nil {
			return btTextOut{}, fmt.Errorf("get backtest path failed: %v", err)
		}
		configPath = filepath.Join(btPath, "config.yml")
	}
	baseDir, err := filepath.Abs(s.DataDir())
	if err != nil {
		return btTextOut{}, err
	}
	rel, err := filepath.Rel(baseDir, configPath)
	if err != nil {
		return btTextOut{}, err
	}
	content, err := readReportSnapshot(baseDir, rel)
	if err != nil {
		return btTextOut{}, fmt.Errorf("read config file failed: %v", err)
	}
	return btTextOut{Data: string(content)}, nil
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
	queries, conn, connErr := s.Conn()
	if connErr != nil {
		return btLogOut{}, connErr
	}
	task, lookupErr := queries.GetTask(ctx, in.TaskID)
	conn.Close()
	if errors.Is(lookupErr, sql.ErrNoRows) || lookupErr == nil && task.Mode != "backtest" {
		return btLogOut{}, fiber.ErrNotFound
	}
	if lookupErr != nil {
		return btLogOut{}, lookupErr
	}
	file, openErr := s.openBacktestLog(task, !args.Filtered())
	if openErr != nil {
		return btLogOut{}, openErr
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
	Files []FileNode `json:"files"`
}

func (s *DevServer) btStratTree(_ context.Context, in btTaskIDIn) (btTreeOut, error) {
	btPath, err := s.getBtReportPath(in.TaskID, "detail.json")
	if err != nil {
		return btTreeOut{}, fmt.Errorf("get backtest path failed: %v", err)
	}
	files := []FileNode{}
	err = filepath.Walk(btPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		relPath, err := filepath.Rel(btPath, path)
		if err != nil {
			return err
		}
		relPath = strings.ReplaceAll(relPath, "\\", "/")
		// only the strat_ directories and their content belong to the strategy snapshot
		parts := strings.Split(relPath, "/")
		if len(parts) > 0 && !strings.HasPrefix(parts[0], "strat_") && parts[0] != "." {
			if info.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if relPath == "." {
			return nil
		}
		if info.IsDir() {
			files = append(files, FileNode{Path: relPath + "/"})
		} else {
			files = append(files, FileNode{Path: relPath, Size: info.Size(), Stamp: info.ModTime().UnixMilli()})
		}
		return nil
	})
	if err != nil {
		return btTreeOut{}, fmt.Errorf("walk directory failed: %v", err)
	}
	return btTreeOut{Files: files}, nil
}

func (s *DevServer) btStratText(_ context.Context, in btStratTextIn) (btTextOut, error) {
	btPath, err := s.getBtReportPath(in.TaskID, "detail.json")
	if err != nil {
		return btTextOut{}, err
	}
	filePath, err := reportFilePath(btPath, in.Path)
	if err != nil {
		return btTextOut{}, err
	}
	file, err := s.openBacktestReportFile(filePath)
	if err != nil {
		return btTextOut{}, err
	}
	defer file.Close()
	content, err := io.ReadAll(file)
	if err != nil {
		return btTextOut{}, err
	}
	if !textx.IsTextContent(content) {
		return btTextOut{}, fiber.NewError(fiber.StatusBadRequest, "report file is not text")
	}
	return btTextOut{Data: string(content)}, nil
}
