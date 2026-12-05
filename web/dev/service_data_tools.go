package dev

import (
	"fmt"
	"net/http"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

func (s *DevServer) startDataTool(args *DataToolsArgs, before func() error, after func(*errs.Error)) (int, string, error) {
	if s.stopped.Load() {
		return 0, "", errs.NewMsg(errs.CodeRunTime, "dev server is stopping")
	}
	if !validActions[args.Action] {
		return 400, "invalid action", nil
	}

	// 验证必填参数
	if args.StartMs > 0 && args.EndMs == 0 {
		if s.Data != nil && s.Data.Clock != nil {
			args.EndMs = s.Data.Clock.TimeMS()
		} else {
			return 0, "", errs.NewMsg(errs.CodeParamRequired, "dev server clock is required")
		}
	}
	var errMsg string
	mustMarket := false
	if args.Action == "export" || args.Action == "import" {
		if args.Folder == "" {
			errMsg = "folder is required"
		}
	} else {
		mustMarket = true
		if args.Exchange == "" || args.Market == "" {
			errMsg = "exchange & market is required"
		}
		if args.Action != "correct" {
			if args.StartMs == 0 {
				errMsg = "startTime is required"
			} else if len(args.Periods) == 0 {
				errMsg = "periods is required"
			}
		}
	}
	if errMsg != "" {
		return 400, errMsg, nil
	}

	if err := s.dataTools.StartTask(); err != nil {
		if before != nil {
			return http.StatusConflict, err.Error(), nil
		}
		return http.StatusBadRequest, err.Error(), nil
	}
	// Keep the admission claim until the asynchronous task is handed off.
	// Every synchronous failure path below must release it.
	claimed := true
	defer func() {
		if claimed {
			s.dataTools.EndTask()
		}
	}()
	deps, cleanup, err := s.dataFor(s.ctx, args.Exchange, args.Market)
	if err != nil {
		return 0, "", err
	}
	defer func() {
		if claimed {
			cleanup()
		}
	}()

	if mustMarket {
		args.Exg = deps.Exchange

		if len(args.Pairs) == 0 {
			symbols := deps.Symbols
			if symbols == nil {
				return 0, "", errs.NewMsg(errs.CodeParamRequired, "dev server symbol state is required")
			}
			exsMap := symbols.GetExSymbols(args.Exchange, args.Market)
			for _, exs := range exsMap {
				args.Pairs = append(args.Pairs, exs.Symbol)
			}
		}
	}

	if !args.Force {
		msgTpl := "\nExchange: %s\nExgReal: %s\nMarket: %s\nPairs: %v\nPeriods: %v\nStartMs: %d\nEndMs: %d\n"
		msg := fmt.Sprintf(msgTpl, args.Exchange, args.ExgReal, args.Market, len(args.Pairs),
			args.Periods, args.StartMs, args.EndMs)
		if args.Action == "download" {
			barNum := 0
			for _, tf := range args.Periods {
				tfMSec := int64(utils2.TFToSecs(tf) * 1000)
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
		return 401, msg, nil
	}

	// 尝试启动任务
	if args.Action == "export" {
		args.Folder = s.ParsePath(args.Folder)
	}

	// The server owns the callback lifetime so Stop/Join cannot leave a
	// maintenance action running against a closed entry session.
	if before != nil {
		if err := before(); err != nil {
			return 0, "", err
		}
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer s.dataTools.EndTask()
		defer cleanup()
		err := s.runDataTools(deps, args)
		if after != nil {
			after(err)
		}
		if err != nil {
			s.logger().Error("data tools task failed",
				zap.String("action", args.Action),
				zap.Error(err))
		}
	}()
	claimed = false

	return 200, "task started", nil
}
