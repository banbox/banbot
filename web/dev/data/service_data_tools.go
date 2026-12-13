package data

import (
	"context"
	"net/http"
	"strings"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	wdata "github.com/banbox/banbot/web/workspace/data"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

type dataToolSubmission struct {
	code    int
	message string
	task    *ormu.Task
}

func (s *Handlers) StartDataTool(ctx context.Context, args *DataToolsArgs, save func(ormu.AddTaskParams) (*ormu.Task, *common.TaskExecution, error)) (dataToolSubmission, error) {
	if s.Stopped.Load() {
		return dataToolSubmission{}, errs.NewMsg(errs.CodeRunTime, "dev server is stopping")
	}
	if args.StartMs > 0 && args.EndMs == 0 {
		if s.Data == nil || s.Data.Clock == nil {
			return dataToolSubmission{}, errs.NewMsg(errs.CodeParamRequired, "dev server clock is required")
		}
		args.EndMs = s.Data.Clock.TimeMS()
	}
	var market *exgmarket.MarketCtx
	mustMarket := wdata.ToolNeedsMarket(args.Action)
	if msg := wdata.CheckTool(args.Action, args.Folder, args.Periods, args.StartMs); msg != "" {
		return dataToolSubmission{code: 400, message: msg}, nil
	}

	if code := s.ClaimMaintenance(); code != http.StatusOK {
		if code == http.StatusServiceUnavailable {
			return dataToolSubmission{}, errs.NewMsg(errs.CodeRunTime, "dev server is stopping")
		}
		if save == nil {
			code = http.StatusBadRequest
		}
		return dataToolSubmission{code: code, message: "another task is running, please wait"}, nil
	}
	// Keep the admission claim until the asynchronous task is handed off.
	// Every synchronous failure path below must release it.
	claimed := true
	defer func() {
		if claimed {
			s.Tools.EndTask()
			s.Wg.Done()
		}
	}()
	runCtx, cancel := context.WithCancel(s.Ctx)
	defer func() {
		if claimed {
			cancel()
		}
	}()
	// export / import work on the shared storage; the other actions on the data venue of the selected market
	// The market is named by label; a runtime with one market needs none, one with several answers the typed
	// several-markets error.
	deps, cleanup := s.Data, func() {}
	if mustMarket {
		var err *errs.Error
		if deps, market, cleanup, err = s.DataFor(runCtx, strings.TrimSpace(args.Market), "data "+args.Action); err != nil {
			return dataToolSubmission{}, err
		}
		args.Market, args.Exg = market.Label, deps.Exchange

		if len(args.Pairs) == 0 {
			if deps.Symbols == nil {
				return dataToolSubmission{}, errs.NewMsg(errs.CodeParamRequired, "dev server symbol state is required")
			}
			for _, exs := range deps.Symbols.ListMarket(market) {
				args.Pairs = append(args.Pairs, exs.Symbol)
			}
		}
	}

	if !args.Force {
		concurrency := 1
		if s.Data != nil && s.Data.Config != nil && s.Data.Config.View() != nil {
			concurrency = s.Data.Config.View().ConcurNum
		}
		return dataToolSubmission{code: 401, message: wdata.ToolPlan(args.Action, args.Market, market.DataVenueID(),
			args.Folder, len(args.Pairs), args.Periods, args.StartMs, args.EndMs, concurrency)}, nil
	}

	// 尝试启动任务
	if args.Action == "export" {
		args.Folder = s.ParsePath(args.Folder)
	}

	result := dataToolSubmission{code: 200, message: "task started"}
	var lease *common.TaskExecution
	if params, details := maintenanceTaskParams(args); details != nil {
		if save == nil {
			save = func(params ormu.AddTaskParams) (*ormu.Task, *common.TaskExecution, error) {
				_, conn, err := s.Conn()
				if err != nil {
					return nil, nil, err
				}
				defer conn.Close()
				tx, txErr := conn.BeginTx(ctx, nil)
				if txErr != nil {
					return nil, nil, txErr
				}
				defer tx.Rollback()
				return s.InsertMaintenanceTask(ctx, tx, params, func(int64) error { return tx.Commit() })
			}
		}
		task, execution, err := save(params)
		if err != nil {
			return dataToolSubmission{}, err
		}
		lease = execution
		result.task = task
		args.run = s.trackMaintenanceTask(task, details, cancel)
	}

	go func() {
		defer s.Wg.Done()
		defer s.Tools.EndTask()
		if lease != nil {
			defer lease.Close()
		}
		defer cancel()
		defer cleanup()
		var runErr *errs.Error
		if runCtx.Err() == nil {
			runErr = s.runDataTools(runCtx, deps, args)
		}
		if args.run != nil {
			args.run.Finish(runCtx.Err(), runErr)
			s.PublishHeavy("", 0)
		}
		if runErr != nil && runCtx.Err() == nil {
			s.Logger().Error("data tools task failed",
				zap.String("action", args.Action),
				zap.Error(runErr))
		}
	}()
	claimed = false

	return result, nil
}
