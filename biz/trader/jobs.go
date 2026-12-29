package trader

import (
	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/orders"

	_ "embed"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"

	utils2 "github.com/banbox/banexg/utils"

	ta "github.com/banbox/banta"
	"go.uber.org/zap"
)

// RefreshJobs loads strategy jobs for one runtime. Every
// mutable registry used by job loading and pair-rotation exits comes from deps.
func RefreshJobs(deps *biz.RuntimeDeps, symbols *catalog.Catalog, pairs []*orm.Instrument,
	pairTfScores map[int32]map[string]float64, showLog bool, pBar *cliui.StagedPrg) (strat.Warms, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime dependencies are required to refresh jobs")
	}
	warms, accOds, err := deps.Strategies.LoadJobs(pairs, pairTfScores, deps.Orders)
	if err != nil {
		return nil, err
	}
	if deps.Core.IsBacktest() {
		// a back-test whose pairs the K-line score all removed fails here with the scores, not later with "no pairs to run"
		if rep := deps.Strategies.TfScoreReport(); rep.NoPairsToRun() {
			return nil, rep.Error()
		}
	}
	if len(accOds) > 0 {
		for acc := range orders.ExecutionMapKeys(accOds, deps) {
			odList := accOds[acc]
			odMgr := biz.GetOdMgr(deps.Trading, acc)
			if odMgr == nil {
				return nil, errs.NewMsg(core.ErrRunTime, "order manager is required for pair rotation: %s", acc)
			}
			if err = odMgr.ExitAndFill(odList, &strat.ExitReq{Tag: core.ExitTagPairDel}); err != nil {
				return nil, err
			}
			engine.FinalizePairRotation(deps.Strategies, deps.Core)
			log.Info("exit old orders as pair rotation", zap.Int("num", len(odList)))
		}
	}
	if showLog {
		deps.Strategies.PrintStratGroups()
	}
	if pBar != nil {
		pBar.SetProgress("loadJobs", 1)
	}
	return warms, nil
}

// RefreshPairs selects pairs for one runtime. Pair admission
// and ban timestamps live on the runtime core.
func RefreshPairs(deps *biz.RuntimeDeps, showLog bool, timeMS int64,
	pBar *cliui.StagedPrg) ([]*orm.Instrument, map[int32]map[string]float64, *errs.Error) {
	if deps == nil || deps.Markets.Len() == 0 || deps.Symbols == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "runtime markets and symbol state are required")
	}
	pairs, err := goods.RefreshPairList(&goods.FilterContext{
		Env:     deps.Env,
		ShowLog: showLog,
	}, timeMS)
	if err != nil {
		return nil, nil, err
	}
	if pBar != nil {
		pBar.SetProgress("loadPairs", 1)
	}
	allPairs := append([]*orm.Instrument(nil), pairs...)
	if cfg := deps.ConfigView(); cfg != nil {
		for _, policy := range cfg.TimeSeriesPolicies() {
			if policy == nil || len(policy.Pairs) == 0 {
				continue
			}
			// a policy names its pairs in each of its markets
			items, err := deps.Symbols.ResolveNames(policy.Pairs, policy.Markets, cfg.QuoteCurrencies()...)
			if err != nil {
				return nil, nil, err
			}
			allPairs = append(allPairs, items...)
		}
	}
	seen := make(map[int32]bool, len(allPairs))
	uniq := allPairs[:0:0]
	for _, ins := range allPairs {
		if !seen[ins.ID] {
			seen[ins.ID] = true
			uniq = append(uniq, ins)
		}
	}
	allPairs = uniq
	pairTfScores, err := deps.Strategies.CalcPairTfScores(allPairs)
	if err != nil {
		return nil, nil, err
	}
	if pBar != nil {
		pBar.SetProgress("tfScores", 1)
	}
	return pairs, pairTfScores, nil
}

// InitOdSubs registers order callbacks against one explicit
// runtime. The callback closure captures typed state once, so order events do
// not discover a runtime through package globals.
func InitOdSubs(deps *biz.RuntimeDeps) {
	if deps == nil {
		return
	}
	state := deps.Strategies
	if state == nil {
		return
	}
	var prices *marketstate.PriceState
	if deps.Market != nil {
		prices = deps.Market.Prices
	}
	stateMap := state.PairStrategiesView()
	subStgys := make(map[string]*strat.TradeStrat)
	for _, items := range stateMap {
		for stgName, stgy := range items {
			if stgy.OnOrderChange != nil || stgy.HedgeOff {
				subStgys[stgName] = stgy
			}
		}
	}
	if len(subStgys) == 0 {
		return
	}
	for _, acc := range state.Accounts() {
		account := acc
		state.AddOdSub(account, func(_ string, od *ormo.InOutOrder, evt int) {
			stgy := subStgys[od.Strategy]
			if stgy == nil {
				return
			}
			job := state.LookupJob(account, strat.EnvKey{Sid: int32(od.Sid), TF: od.Timeframe}, od.Strategy)
			if job == nil {
				return
			}
			if deps.Core != nil && deps.Core.IsLive() && !engine.Of(job).IsWarmUpState() && prices != nil && deps.Clock != nil {
				// latest price from the data venue of the job's market
				if exchange := deps.MarketFor(job.Ins).DataExchange(); exchange == nil {
					log.Warn("refresh latest price fail: no market serves the pair", zap.String("pair", job.Ins.Symbol))
				} else if err := prices.RefreshLatestPriceAt(deps.Clock.TimeMS(), exchange, deps.Symbols, job.Ins); err != nil {
					log.Warn("refresh latest price fail", zap.String("pair", job.Ins.Symbol), zap.Error(err))
				}
			}
			pending := engine.Of(job).PendingEntryCount()
			if deps.Orders != nil {
				openOds, lock := deps.Orders.GetOpenODs(account)
				lock.Lock()
				var curOpens []*ormo.InOutOrder
				if bars, ok := biz.GetOdMgr(deps.Trading, account).(accountpkg.BarObserver); ok {
					curOpens = bars.CachedOpenOrders(openOds) // reuses the previous sort while the order set is unchanged
				} else {
					curOpens = orders.ExecutionOpenOrders(openOds, deps)
				}
				lock.Unlock()
				engine.Of(job).Eng().UpdateOrders(curOpens)
			} else {
				engine.Of(job).Eng().UpdateOrders(nil)
			}
			if pending > 0 {
				engine.Of(job).AddOrderCount(pending)
			}
			if stgy.HedgeOff && evt == strat.OdChgEnterFill {
				orders.CloseSideOrders(job, !od.Short)
			}
			if stgy.OnOrderChange != nil {
				stgy.OnOrderChange(job, od, evt)
			}
			requests := engine.Of(job).ExecutionSnapshot()
			if len(requests.Entrys) > 0 || len(requests.Exits) > 0 {
				mgr := biz.GetOdMgr(deps.Trading, account)
				if mgr != nil {
					if _, _, err := mgr.ProcessOrders(job); err != nil {
						log.Error("process orders fail", zap.Error(err))
					}
				}
			}
			// A close-on-remove job remains in AccJobs until its terminal
			// callback so this route stays valid across pair rotation.
			engine.FinalizePairRotation(state, deps.Core)
		})
	}
}

/*
AddBatchJob
Add batch entry tasks, scheduled by the runtime clock.
Even if the job has no entry tasks, this method should be called to postpone the entry time TFEnterMS
添加批量入场任务（使用运行时时钟）。
即使job没有入场任务，也应该调用此方法，用于推迟入场时间TFEnterMS
*/
func AddBatchJob(deps *biz.RuntimeDeps, state *engine.BatchState, account, tf string, job *strat.StratJob, infoEnv *ta.BarEnv) {
	if deps == nil || deps.Clock == nil {
		log.Error("batch job requires runtime dependencies with a clock")
		return
	}
	if state == nil || job == nil || job.Strat == nil || job.Ins == nil {
		return
	}
	key := tf + "_" + account + "_" + job.Strat.Name
	pair, sid := job.Ins.Symbol, job.Ins.ID
	pairKey := engine.BatchTaskKey(sid, false)
	if infoEnv != nil {
		pair, sid = infoEnv.Symbol, strat.EnvSid(infoEnv)
		pairKey = engine.BatchTaskKey(sid, true)
	}
	nowMS := deps.Clock.TimeMS()
	state.AddTask(key, pairKey, &strat.JobEnv{Job: job, Env: infoEnv, Sid: sid, Symbol: pair},
		int64(utils2.TFToSecs(tf)*1000), nowMS+core.DelayBatchMS)
}

// TryFireBatches is the explicit-runtime batch execution path.
// It resolves both open orders and order managers from the supplied runtime;
// no package-level order registry is consulted on this hot path.
func TryFireBatches(deps *biz.RuntimeDeps, state *engine.BatchState, currMS int64, isWarmUp bool) int {
	if deps == nil || deps.Orders == nil || deps.Trading == nil {
		log.Error("runtime batch execution requires typed order and trading state")
		return 0
	}
	return tryFireBatches(state, currMS, isWarmUp, deps)
}

func tryFireBatches(state *engine.BatchState, currMS int64, isWarmUp bool,
	deps *biz.RuntimeDeps) int {
	if state == nil {
		return 0
	}
	orderState, trading, defaultAccount := deps.Orders, deps.Trading, deps.DefaultAccount
	readyItems, waitNum := state.TakeReady(currMS, orders.OrderedBacktestFor(deps))

	var err *errs.Error
	for _, item := range readyItems {
		openOds, lock := orderState.GetOpenODs(item.Account)
		lock.Lock()
		allOrders := orders.ExecutionOpenOrders(openOds, deps)
		lock.Unlock()
		for _, job := range item.MainJobs {
			bindBatchJobRuntime(job, deps)
			engine.Of(job).Eng().InitBar(allOrders)
		}
		if len(item.InfoJobs) > 0 {
			num1, num2 := 0, 0
			for _, j := range item.InfoJobs {
				bindBatchJobRuntime(j.Job, deps)
				inNum, outNum := strat.GetJobInOutNum(j.Job)
				num1 += inNum
				num2 += outNum
			}
			withDecisionTF(item.InfoJobs, item.TimeFrame, func() {
				item.Strategy.OnBatchInfos(item.TimeFrame, item.InfoJobs)
			})
			num3, num4 := 0, 0
			for _, j := range item.InfoJobs {
				inNum, outNum := strat.GetJobInOutNum(j.Job)
				num3 += inNum
				num4 += outNum
			}
			if num3 > num1 || num4 > num2 {
				log.Warn("Open/Close order in OnBatchInfos not support, please call `biz.ProcessJobOrders(s)` manually")
			}
		}
		if len(item.MainJobs) > 0 {
			// Check all batch tasks at this time and decide which ones to enter or exit
			// 检查此时间所有批量任务，决定哪些入场或那些出场
			item.Strategy.OnBatchJobs(item.MainJobs)
			// Perform entry/exit tasks
			// 执行入场/出场任务
			if !isWarmUp {
				account := item.Account
				if defaultAccount != "" {
					account = defaultAccount
				}
				odMgr := trading.OrderManager(account)
				if odMgr == nil {
					log.Error("process orders fail: order manager is not initialized", zap.String("account", account))
					continue
				}
				for _, job := range item.MainJobs {
					bindBatchJobRuntime(job, deps)
					deps.Strategies.ApplyAdviceReview(job, reviewBook(odMgr))
					_, _, err = odMgr.ProcessOrders(job)
					if err != nil {
						log.Error("process orders fail", zap.Error(err))
					}
				}
			}
		}
	}
	return waitNum
}

func bindBatchJobRuntime(job *strat.StratJob, deps *biz.RuntimeDeps) {
	if job == nil || deps == nil {
		return
	}
	var prices *marketstate.PriceState
	if deps.Market != nil {
		prices = deps.Market.Prices
	}
	engine.Of(job).BindRuntimeMarket(prices, deps.Clock)
}

// withDecisionTF runs an OnBatchInfos callback with every job marked as deciding on a bar of tf.
func withDecisionTF(jobs map[int32]*strat.JobEnv, tf string, callback func()) {
	list := make([]*strat.StratJob, 0, len(jobs))
	for _, j := range jobs {
		if j != nil && j.Job != nil {
			list = append(list, j.Job)
		}
	}
	var nest func(i int)
	nest = func(i int) {
		if i == len(list) {
			callback()
			return
		}
		engine.Of(list[i]).WithDecisionTF(tf, func() { nest(i + 1) })
	}
	nest(0)
}

// reviewBook is what an order manager can tell the reviews, nil when it keeps nothing beyond the order views.
func reviewBook(mgr any) engine.ReviewBook {
	book, _ := mgr.(engine.ReviewBook)
	return book
}
