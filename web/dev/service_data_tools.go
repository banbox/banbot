package dev

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

type dataToolSubmission struct {
	code    int
	message string
	task    *ormu.Task
}

func (s *DevServer) startDataTool(ctx context.Context, args *DataToolsArgs, save func(ormu.AddTaskParams) (*ormu.Task, *taskExecution, error)) (dataToolSubmission, error) {
	if s.stopped.Load() {
		return dataToolSubmission{}, errs.NewMsg(errs.CodeRunTime, "dev server is stopping")
	}
	if !validActions[args.Action] {
		return dataToolSubmission{code: 400, message: "invalid action"}, nil
	}

	// 验证必填参数
	if args.StartMs > 0 && args.EndMs == 0 {
		if s.Data != nil && s.Data.Clock != nil {
			args.EndMs = s.Data.Clock.TimeMS()
		} else {
			return dataToolSubmission{}, errs.NewMsg(errs.CodeParamRequired, "dev server clock is required")
		}
	}
	var errMsg string
	mustMarket := false
	var market *exg.MarketCtx
	if args.Action == "export" || args.Action == "import" {
		if args.Folder == "" {
			errMsg = "folder is required"
		}
	} else {
		mustMarket = true
		if args.Action != "correct" {
			if args.StartMs == 0 {
				errMsg = "startTime is required"
			} else if len(args.Periods) == 0 {
				errMsg = "periods is required"
			}
		}
	}
	if errMsg != "" {
		return dataToolSubmission{code: 400, message: errMsg}, nil
	}
	if args.Action == "download" {
		for _, tf := range args.Periods {
			seconds, err := utils2.TFToSecSafe(tf)
			if err != nil || seconds <= 0 {
				return dataToolSubmission{code: 400, message: "invalid download timeframe"}, nil
			}
		}
	}

	if code := s.claimMaintenance(); code != http.StatusOK {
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
			s.dataTools.EndTask()
			s.wg.Done()
		}
	}()
	runCtx, cancel := context.WithCancel(s.ctx)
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
		if deps, market, cleanup, err = s.dataFor(runCtx, strings.TrimSpace(args.Market), "data "+args.Action); err != nil {
			return dataToolSubmission{}, err
		}
		args.Market, args.Exg = market.Label, deps.Exchange

		if len(args.Pairs) == 0 {
			symbols := deps.Symbols
			if symbols == nil {
				return dataToolSubmission{}, errs.NewMsg(errs.CodeParamRequired, "dev server symbol state is required")
			}
			exsMap := symbols.ListMarket(market)
			for _, exs := range exsMap {
				args.Pairs = append(args.Pairs, exs.Symbol)
			}
		}
	}

	if !args.Force {
		msgTpl := "\nMarket: %s\nVenue: %s\nPairs: %v\nPeriods: %v\nStartMs: %d\nEndMs: %d\n"
		msg := fmt.Sprintf(msgTpl, args.Market, market.DataVenueID(), len(args.Pairs),
			args.Periods, args.StartMs, args.EndMs)
		if args.Action == "download" {
			barNum := 0
			for _, tf := range args.Periods {
				tfMSec := int64(utils2.TFToSecs(tf)) * 1000
				singleNum := int((args.EndMs - args.StartMs) / tfMSec)
				barNum += singleNum * len(args.Pairs)
			}
			concurrency := 1
			if s.Data != nil && s.Data.Config != nil && s.Data.Config.View() != nil && s.Data.Config.View().ConcurNum > 0 {
				concurrency = s.Data.Config.View().ConcurNum
			}
			totalMins := barNum/concurrency/core.DownKNumMin + 1
			msg += fmt.Sprintf("Cost Time: %d Hours %d Minutes", totalMins/60, totalMins%60)
		} else if !mustMarket {
			msg = fmt.Sprintf("\nFolder: %s", args.Folder)
		}
		return dataToolSubmission{code: 401, message: msg}, nil
	}

	// 尝试启动任务
	if args.Action == "export" {
		args.Folder = s.ParsePath(args.Folder)
	}

	result := dataToolSubmission{code: 200, message: "task started"}
	var lease *taskExecution
	if params, details := maintenanceTaskParams(args); details != nil {
		if save == nil {
			save = func(params ormu.AddTaskParams) (*ormu.Task, *taskExecution, error) {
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
				return s.insertMaintenanceTask(ctx, tx, params, func(int64) error { return tx.Commit() })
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
		defer s.wg.Done()
		defer s.dataTools.EndTask()
		if lease != nil {
			defer lease.close()
		}
		defer cancel()
		defer cleanup()
		var runErr *errs.Error
		if runCtx.Err() == nil {
			runErr = s.runDataTools(runCtx, deps, args)
		}
		if args.run != nil {
			args.run.finish(runCtx.Err(), runErr)
			s.BroadcastWS("", map[string]interface{}{"type": "heavyPrg", "name": "", "progress": 0})
		}
		if runErr != nil && runCtx.Err() == nil {
			s.logger().Error("data tools task failed",
				zap.String("action", args.Action),
				zap.Error(runErr))
		}
	}()
	claimed = false

	return result, nil
}

func (s *DevServer) claimMaintenance() int {
	s.dataTools.runningMux.Lock()
	defer s.dataTools.runningMux.Unlock()
	if s.stopped.Load() {
		return http.StatusServiceUnavailable
	}
	if s.dataTools.running {
		return http.StatusConflict
	}
	s.dataTools.running = true
	s.wg.Add(1)
	return http.StatusOK
}
