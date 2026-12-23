package data

import (
	"context"
	"database/sql"
	"errors"

	"net/http"
	"strings"

	bdata "github.com/banbox/banbot/data"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/archive"
	"github.com/banbox/banbot/orm/ormu"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/fail"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

// ToolArgs is one data maintenance request: download, export, import, purge or correct.
type ToolArgs struct {
	Action string `json:"action" validate:"required"`
	Folder string `json:"folder"`
	// Market is the label of the runtime market a download / purge / correct works on. It may be empty when the
	// runtime has one market.
	Market string `json:"market"`
	// Exg is the data venue of that market; the server sets it.
	Exg         banexg.Venue `json:"-"`
	Pairs       []string     `json:"pairs"`
	Periods     []string     `json:"periods"`
	StartMs     int64        `json:"startMs"`
	EndMs       int64        `json:"endMs"`
	Force       bool         `json:"force"`
	Concurrency int          `json:"concurrency"`
	Config      string       `json:"config"`
	run         *sched.MaintenanceRun
}

// ReportMaintenanceStage updates the task center independently of the legacy WebSocket progress stages.
func (args *ToolArgs) ReportMaintenanceStage(stage string) {
	if args.run != nil {
		args.run.Stage(stage)
	}
}

// AddMaintenanceRecords counts rows accepted by a successful storage write.
func (args *ToolArgs) AddMaintenanceRecords(count int64) {
	if args.run != nil {
		args.run.Records(count)
	}
}

// ToolRunner executes the data tools; the entry package owns the implementation.
type ToolRunner func(context.Context, *bdata.RuntimeDeps, *ToolArgs, *cliui.StagedPrg) *errs.Error

// TaskParams is the task center row of an import, export or download; other actions have none (nil details).
func (args *ToolArgs) TaskParams() (ormu.AddTaskParams, *tasks.Maintenance) {
	switch args.Action {
	case "import", "export", "download":
	default:
		return ormu.AddTaskParams{}, nil
	}
	return tasks.NewMaintenance(tasks.MaintenanceSpec{Import: args.Action == "import", Export: args.Action == "export", Market: args.Market,
		Venue: exgvenue.VenueID(args.Exg), Folder: args.Folder, Pairs: args.Pairs, Periods: args.Periods,
		StartMS: args.StartMs, EndMS: args.EndMs})
}

// ToolHost is what the data tools need from the dev server: the runtime, the maintenance admission gate and
// the task center.
type ToolHost interface {
	Runtime() *bdata.RuntimeDeps
	BaseContext() context.Context
	Scheduler() *sched.Scheduler
	Stopping() bool
	// ClaimMaintenance admits one maintenance task (http status code); ReleaseMaintenance gives the claim back.
	ClaimMaintenance() int
	ReleaseMaintenance()
	DataFor(ctx context.Context, label, operation string) (*bdata.RuntimeDeps, *exgmarket.MarketCtx, func(), *errs.Error)
	ParsePath(path string) string
	Conn() (*ormu.Queries, *sqlitex.TrackedDB, *errs.Error)
	InsertMaintenanceTask(ctx context.Context, tx *sql.Tx, params ormu.AddTaskParams, commit func(int64) error) (*ormu.Task, *sched.Lease, error)
	PublishHeavy(name string, progress float64)
	Logger() *zap.Logger
	Maintenance() ToolRunner
}

// ToolSubmission is the outcome of StartTool: an HTTP style code, its message and the task center entry.
type ToolSubmission struct {
	Code    int
	Message string
	Task    *ormu.Task
}

// SaveTask inserts the task center row of a maintenance task and acquires its lease.
type SaveTask func(ormu.AddTaskParams) (*ormu.Task, *sched.Lease, error)

// StartTool validates args and, with Force, starts the tool in the background. Without Force it answers code
// 401 with the plan. save inserts the task row (nil: its own transaction).
func StartTool(ctx context.Context, h ToolHost, args *ToolArgs, save SaveTask) (ToolSubmission, error) {
	if h.Stopping() {
		return ToolSubmission{}, errs.NewMsg(errs.CodeRunTime, "dev server is stopping")
	}
	deps := h.Runtime()
	if args.StartMs > 0 && args.EndMs == 0 {
		if deps == nil || deps.Clock == nil {
			return ToolSubmission{}, errs.NewMsg(errs.CodeParamRequired, "dev server clock is required")
		}
		args.EndMs = deps.Clock.TimeMS()
	}
	var market *exgmarket.MarketCtx
	mustMarket := ToolNeedsMarket(args.Action)
	if msg := CheckTool(args.Action, args.Folder, args.Periods, args.StartMs, args.EndMs); msg != "" {
		return ToolSubmission{Code: 400, Message: msg}, nil
	}

	if code := h.ClaimMaintenance(); code != http.StatusOK {
		if code == http.StatusServiceUnavailable {
			return ToolSubmission{}, errs.NewMsg(errs.CodeRunTime, "dev server is stopping")
		}
		if save == nil {
			code = http.StatusBadRequest
		}
		return ToolSubmission{Code: code, Message: "another task is running, please wait"}, nil
	}
	// Keep the admission claim until the asynchronous task is handed off.
	// Every synchronous failure path below must release it.
	claimed := true
	defer func() {
		if claimed {
			h.ReleaseMaintenance()
		}
	}()
	runCtx, cancel := context.WithCancel(h.BaseContext())
	defer func() {
		if claimed {
			cancel()
		}
	}()
	// export / import work on the shared storage; the other actions on the data venue of the selected market
	// The market is named by label; a runtime with one market needs none, one with several answers the typed
	// several-markets error.
	runDeps, cleanup := deps, func() {}
	if mustMarket {
		var err *errs.Error
		if runDeps, market, cleanup, err = h.DataFor(runCtx, strings.TrimSpace(args.Market), "data "+args.Action); err != nil {
			return ToolSubmission{}, err
		}
		args.Market, args.Exg = market.Label, runDeps.Exchange

		if len(args.Pairs) == 0 {
			if runDeps.Symbols == nil {
				return ToolSubmission{}, errs.NewMsg(errs.CodeParamRequired, "dev server symbol state is required")
			}
			for _, exs := range runDeps.Symbols.ListMarket(market) {
				args.Pairs = append(args.Pairs, exs.Symbol)
			}
		}
	}

	if !args.Force {
		concurrency := 1
		if deps != nil && deps.Config != nil && deps.Config.View() != nil {
			concurrency = deps.Config.View().ConcurNum
		}
		return ToolSubmission{Code: 401, Message: ToolPlan(args.Action, args.Market, market.DataVenueID(),
			args.Folder, len(args.Pairs), args.Periods, args.StartMs, args.EndMs, concurrency)}, nil
	}

	if args.Action == "export" {
		args.Folder = h.ParsePath(args.Folder)
		if archive.HasExport(args.Folder) {
			return ToolSubmission{Code: 400, Message: archive.ErrExportExists}, nil
		}
	}

	result := ToolSubmission{Code: 200, Message: "task started"}
	var lease *sched.Lease
	if params, details := args.TaskParams(); details != nil {
		if save == nil {
			save = func(params ormu.AddTaskParams) (*ormu.Task, *sched.Lease, error) {
				_, conn, err := h.Conn()
				if err != nil {
					return nil, nil, err
				}
				defer conn.Close()
				tx, txErr := conn.BeginTx(ctx, nil)
				if txErr != nil {
					return nil, nil, txErr
				}
				defer tx.Rollback()
				return h.InsertMaintenanceTask(ctx, tx, params, func(int64) error { return tx.Commit() })
			}
		}
		task, execution, err := save(params)
		if err != nil {
			return ToolSubmission{}, err
		}
		lease = execution
		result.Task = task
		args.run = h.Scheduler().TrackMaintenance(task, details, cancel)
	}

	goroutine.Go(ctx, "data.StartTool", func() {
		defer h.ReleaseMaintenance()
		if lease != nil {
			defer lease.Close()
		}
		defer cancel()
		defer cleanup()
		var runErr *errs.Error
		if runCtx.Err() == nil {
			runErr = runTools(runCtx, h, runDeps, args)
		}
		if args.run != nil {
			args.run.Finish(runCtx.Err(), runErr)
			h.PublishHeavy("", 0)
		}
		if runErr != nil && runCtx.Err() == nil {
			h.Logger().Error("data tools task failed", zap.String("action", args.Action), zap.Error(runErr))
		}
	})
	claimed = false

	return result, nil
}

func runTools(ctx context.Context, h ToolHost, deps *bdata.RuntimeDeps, args *ToolArgs) *errs.Error {
	run := h.Maintenance()
	if run == nil {
		return errs.NewMsg(errs.CodeParamRequired, "dev server maintenance runner is required")
	}
	stages, weights := ToolProgress(args.Action)
	pBar := cliui.NewStagedPrg(stages, weights)
	pBar.AddTrigger("", func(task string, progress float64) {
		if args.run != nil {
			args.run.Progress(progress)
		}
		h.PublishHeavy(task, progress)
	})
	return run(ctx, deps, args, pBar)
}

// StartCatalogDownload runs the download of one catalog series range as a tracked maintenance task. tx holds the
// idempotency lookup of the caller; finish commits it with the new task ID. repo is the series repository the range
// is written to; nil uses the runtime storage.
func StartCatalogDownload(ctx context.Context, h ToolHost, deps *bdata.RuntimeDeps, repo ormSeries.SeriesRepo, args DownloadArgs, sub *orm.Subscription,
	marketLabel string, tx *sql.Tx, finish func(int64) error) (*ormu.Task, error) {
	if repo == nil {
		repo = ormSeries.NewSeriesRepo(deps.Storage)
	}
	switch h.ClaimMaintenance() {
	case fiber.StatusConflict:
		return nil, fiber.NewError(fiber.StatusConflict, DownloadBusy)
	case fiber.StatusServiceUnavailable:
		return nil, fiber.NewError(fiber.StatusServiceUnavailable, "dev server is stopping")
	}
	started := false
	defer func() {
		if !started {
			h.ReleaseMaintenance()
		}
	}()

	params, details := (&ToolArgs{
		Action: "download", Market: marketLabel, Exg: deps.Venue(),
		Pairs: []string{sub.Ins.Symbol}, Periods: []string{sub.TimeFrame},
		StartMs: args.StartMS, EndMs: args.EndMS,
	}).TaskParams()
	details.Records = nil
	params.Info = details.Encode()
	task, lease, err := h.InsertMaintenanceTask(ctx, tx, params, finish)
	if err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithTimeout(h.BaseContext(), DownloadTimeout)
	run := h.Scheduler().TrackMaintenance(task, details, cancel)
	goroutine.Go(ctx, "data.StartCatalogDownload", func() {
		defer h.ReleaseMaintenance()
		defer lease.Close()
		defer cancel()
		run.Stage(tasks.MaintenanceDownloading)
		runErr := deps.Catalog.EnsureSeriesSubsRange(runCtx, repo,
			[]*orm.Subscription{sub}, args.StartMS, args.EndMS)
		if runCtx.Err() == context.DeadlineExceeded {
			runErr = errs.NewMsg(errs.CodeTimeout, "series download timed out")
			run.Finish(nil, runErr)
		} else {
			run.Finish(runCtx.Err(), runErr)
		}
		if runErr != nil {
			h.Logger().Error("series download failed", zap.Int64("task_id", task.ID), zap.Error(runErr))
		}
	})
	started = true
	return task, nil
}

// DownloadTaskOut is the status of one data download task.
type DownloadTaskOut struct {
	ID          int64              `json:"id"`
	Status      int64              `json:"status"`
	Progress    float64            `json:"progress"`
	Pairs       string             `json:"pairs"`
	Periods     string             `json:"periods"`
	CreateAt    int64              `json:"createAt"`
	StartAt     int64              `json:"startAt"`
	StopAt      int64              `json:"stopAt"`
	Maintenance *tasks.Maintenance `json:"maintenance"`
}

// NewDownloadTaskOut renders a download task with its maintenance details.
func NewDownloadTaskOut(task *ormu.Task) DownloadTaskOut {
	return DownloadTaskOut{ID: task.ID, Status: task.Status, Progress: task.Progress, Pairs: task.Pairs, Periods: task.Periods,
		CreateAt: task.CreateAt, StartAt: task.StartAt, StopAt: task.StopAt, Maintenance: tasks.MaintenanceOf(task)}
}

// Err is the tool error of a refused submission (nil when the task started); busy submissions are retryable.
func (r ToolSubmission) Err(stage, field string) error {
	switch {
	case r.Code == 0 || r.Code == http.StatusOK:
		return nil
	case r.Code == http.StatusConflict || r.Code == http.StatusBadRequest && strings.Contains(r.Message, "running"):
		return &mcp.ToolError{Code: mcp.CodeInProgress, Stage: stage, Field: field, Reason: r.Message, Retryable: true, RetryAfterMS: 1000}
	}
	return &mcp.ToolError{Stage: stage, Field: field, Reason: fail.Bounded(r.Message)}
}

// DownloadFailure maps the failures of a series download the page can act on to HTTP errors; ok is false for
// the rest.
func DownloadFailure(err error) (out error, ok bool) {
	var httpErr *fiber.Error
	var toolErr *mcp.ToolError
	switch {
	case errors.As(err, &httpErr):
		return httpErr, true
	case !errors.As(err, &toolErr):
	case toolErr.Stage == "conflict":
		return fiber.NewError(fiber.StatusConflict, toolErr.Reason), true
	case toolErr.Stage == "lookup":
		return fiber.NewError(fiber.StatusNotFound, "original download task was removed"), true
	case toolErr.Stage == "submission" && toolErr.Reason == DownloadBusy:
		return fiber.NewError(fiber.StatusConflict, DownloadBusy), true
	}
	return nil, false
}

// ToolsIn starts one data maintenance task: download, export, import, purge or correct.
type ToolsIn struct {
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

// Args is the request ToolsIn describes.
func (in ToolsIn) Args() *ToolArgs {
	return &ToolArgs{Action: in.Action, Folder: in.Folder, Market: in.Market, Pairs: in.Pairs, Periods: in.Periods,
		StartMs: in.StartMs, EndMs: in.EndMs, Force: in.Force, Concurrency: in.Concurrency, Config: in.Config}
}
