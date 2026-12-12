package biz

import (
	"embed"
	_ "embed"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
	"os"
	"path"
	"path/filepath"

	"github.com/banbox/banbot/com"

	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	ta "github.com/banbox/banta"
	"go.uber.org/zap"
)

//go:embed config.yml
var configData []byte

//go:embed config.local.yml
var configLocalData []byte

//go:embed zh-CN/*
var zhCNData embed.FS

//go:embed en-US/*
var enUSData embed.FS

// RefreshJobsWithRuntimeDeps loads strategy jobs for one runtime. Every
// mutable registry used by job loading and pair-rotation exits comes from deps.
func RefreshJobsWithRuntimeDeps(deps *RuntimeDeps, symbols *orm.Catalog, pairs []*orm.Instrument,
	pairTfScores map[int32]map[string]float64, showLog bool, pBar *utils.StagedPrg) (strat.Warms, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime dependencies are required to refresh jobs")
	}
	warms, accOds, err := strat.LoadStratJobsWithState(deps.Strategies, deps.Core, symbols, pairs, pairTfScores, deps.Orders)
	if err != nil {
		return nil, err
	}
	if len(accOds) > 0 {
		for acc := range executionMapKeys(accOds, deps) {
			odList := accOds[acc]
			odMgr := GetOdMgrWithState(deps.Trading, acc)
			if odMgr == nil {
				return nil, errs.NewMsg(core.ErrRunTime, "order manager is required for pair rotation: %s", acc)
			}
			if err = odMgr.ExitAndFill(odList, &strat.ExitReq{Tag: core.ExitTagPairDel}); err != nil {
				return nil, err
			}
			strat.FinalizePairRotation(deps.Strategies, deps.Core)
			log.Info("exit old orders as pair rotation", zap.Int("num", len(odList)))
		}
	}
	if showLog {
		strat.PrintStratGroupsWithState(deps.Strategies, deps.Core)
	}
	if pBar != nil {
		pBar.SetProgress("loadJobs", 1)
	}
	return warms, nil
}

// RefreshPairsWithRuntimeDeps selects pairs for one runtime. Pair admission
// and ban timestamps live on the runtime core.
func RefreshPairsWithRuntimeDeps(deps *RuntimeDeps, showLog bool, timeMS int64,
	pBar *utils.StagedPrg) ([]*orm.Instrument, map[int32]map[string]float64, *errs.Error) {
	if deps == nil || deps.Markets.Len() == 0 || deps.Symbols == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "runtime markets and symbol state are required")
	}
	dataDir := ""
	if deps.Config != nil {
		dataDir = deps.Config.DataDir
	}
	pairs, err := goods.RefreshPairListWithRuntimeDeps(&goods.RuntimeDeps{
		Env: &rtenv.Env{Core: deps.Core, Clock: deps.Clock, Storage: deps.Storage, Symbols: deps.Symbols, Markets: deps.Markets, Config: config.WrapSnapshot(deps.ConfigView(), dataDir)},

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
		for _, policy := range cfg.RunPolicy {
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
	pairTfScores, err := strat.CalcPairTfScoresWithState(deps.Strategies, deps.Symbols, nil, allPairs)
	if err != nil {
		return nil, nil, err
	}
	if pBar != nil {
		pBar.SetProgress("tfScores", 1)
	}
	return pairs, pairTfScores, nil
}

// InitOdSubsWithRuntimeDeps registers order callbacks against one explicit
// runtime. The callback closure captures typed state once, so order events do
// not discover a runtime through package globals.
func InitOdSubsWithRuntimeDeps(deps *RuntimeDeps) {
	if deps == nil {
		return
	}
	state := deps.Strategies
	if state == nil {
		return
	}
	var prices *com.PriceState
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
			if deps.Core != nil && deps.Core.LiveMode && !job.IsWarmUpState() && prices != nil && deps.Clock != nil {
				// latest price from the data venue of the job's market
				if exchange := deps.MarketFor(job.Ins).DataExchange(); exchange == nil {
					log.Warn("refresh latest price fail: no market serves the pair", zap.String("pair", job.Ins.Symbol))
				} else if err := prices.RefreshLatestPriceAt(deps.Clock.TimeMS(), exchange, deps.Symbols, job.Ins); err != nil {
					log.Warn("refresh latest price fail", zap.String("pair", job.Ins.Symbol), zap.Error(err))
				}
			}
			pending := job.PendingEntryCount()
			if deps.Orders != nil {
				openOds, lock := deps.Orders.GetOpenODs(account)
				lock.Lock()
				var curOpens []*ormo.InOutOrder
				if local, ok := GetOdMgrWithState(deps.Trading, account).(*SimBroker); ok && local != nil {
					curOpens = local.cachedOpenOrders(openOds) // reuses the previous sort while the order set is unchanged
				} else {
					curOpens = executionOpenOrders(openOds, deps)
				}
				lock.Unlock()
				job.UpdateOrders(curOpens)
			} else {
				job.UpdateOrders(nil)
			}
			if pending > 0 {
				job.AddOrderCount(pending)
			}
			if stgy.HedgeOff && evt == strat.OdChgEnterFill {
				closeSideOrders(job, !od.Short)
			}
			if stgy.OnOrderChange != nil {
				stgy.OnOrderChange(job, od, evt)
			}
			requests := job.ExecutionSnapshot()
			if len(requests.Entrys) > 0 || len(requests.Exits) > 0 {
				mgr := GetOdMgrWithState(deps.Trading, account)
				if mgr != nil {
					if _, _, err := mgr.ProcessOrders(job); err != nil {
						log.Error("process orders fail", zap.Error(err))
					}
				}
			}
			// A close-on-remove job remains in AccJobs until its terminal
			// callback so this route stays valid across pair rotation.
			strat.FinalizePairRotation(state, deps.Core)
		})
	}
}

// applyHedgeOff closes the opposite side of a one-way strategy when an entry
// fills. Execution-backed managers call it inside the callback's order-event
// scope so the close requests get event-derived command IDs.
func applyHedgeOff(job *strat.StratJob, od *ormo.InOutOrder, evt int) {
	if job == nil || job.Strat == nil || od == nil || !job.Strat.HedgeOff || evt != strat.OdChgEnterFill {
		return
	}
	closeSideOrders(job, !od.Short)
}

// flushCallbackOrders submits requests a strategy queued inside OnOrderChange
// and finalises pair rotation, as the legacy subscription does. It must run
// outside the manager mutex. A recursive call while the job's drain loop is
// active returns immediately (BeginOrderProcessing) and the owner drains.
func flushCallbackOrders(deps *RuntimeDeps, job *strat.StratJob, process func(*strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error)) {
	if job == nil || process == nil {
		return
	}
	requests := job.ExecutionSnapshot()
	if len(requests.Entrys) > 0 || len(requests.Exits) > 0 {
		if _, _, err := process(job); err != nil {
			log.Error("process orders fail", zap.Error(err))
		}
	}
	if deps != nil && job.PairRemovalPending() {
		strat.FinalizePairRotation(deps.Strategies, deps.Core)
	}
}

func closeSideOrders(s *strat.StratJob, isShort bool) {
	snapshot := s.ExecutionSnapshot()
	var closeList = snapshot.LongOrders
	if isShort {
		closeList = snapshot.ShortOrders
	}
	if len(closeList) > 0 {
		for _, o := range closeList {
			if o.Status >= ormo.InOutStatusPartEnter && o.Status <= ormo.InOutStatusPartExit {
				_ = s.CloseOrders(&strat.ExitReq{
					Tag:     core.ExitTagHedgeOff,
					OrderID: o.ID,
					Force:   true,
					Log:     true,
				})
			}
		}
	}
}

/*
AddBatchJob
Add batch entry tasks.
Even if the job has no entry tasks, this method should be called to postpone the entry time TFEnterMS
添加批量入场任务。
即使job没有入场任务，也应该调用此方法，用于推迟入场时间TFEnterMS
*/

/*
AddBatchJobWithRuntimeDeps
Add batch entry tasks, scheduled by the runtime clock.
Even if the job has no entry tasks, this method should be called to postpone the entry time TFEnterMS
添加批量入场任务（使用运行时时钟）。
即使job没有入场任务，也应该调用此方法，用于推迟入场时间TFEnterMS
*/
func AddBatchJobWithRuntimeDeps(deps *RuntimeDeps, state *strat.BatchState, account, tf string, job *strat.StratJob, infoEnv *ta.BarEnv) {
	if deps == nil || deps.Clock == nil {
		log.Error("batch job requires runtime dependencies with a clock")
		return
	}
	if state == nil || job == nil || job.Strat == nil || job.Ins == nil {
		return
	}
	key := tf + "_" + account + "_" + job.Strat.Name
	pair, sid := job.Ins.Symbol, job.Ins.ID
	pairKey := strat.BatchTaskKey(sid, false)
	if infoEnv != nil {
		pair, sid = infoEnv.Symbol, strat.EnvSid(infoEnv)
		pairKey = strat.BatchTaskKey(sid, true)
	}
	nowMS := deps.Clock.TimeMS()
	state.AddTask(key, pairKey, &strat.JobEnv{Job: job, Env: infoEnv, Sid: sid, Symbol: pair},
		int64(utils2.TFToSecs(tf)*1000), nowMS+core.DelayBatchMS)
}

// TryFireBatchesWithRuntimeDeps is the explicit-runtime batch execution path.
// It resolves both open orders and order managers from the supplied runtime;
// no package-level order registry is consulted on this hot path.
func TryFireBatchesWithRuntimeDeps(deps *RuntimeDeps, state *strat.BatchState, currMS int64, isWarmUp bool) int {
	if deps == nil || deps.Orders == nil || deps.Trading == nil {
		log.Error("runtime batch execution requires typed order and trading state")
		return 0
	}
	return tryFireBatches(state, currMS, isWarmUp, deps)
}

func tryFireBatches(state *strat.BatchState, currMS int64, isWarmUp bool,
	deps *RuntimeDeps) int {
	if state == nil {
		return 0
	}
	orderState, trading, defaultAccount := deps.Orders, deps.Trading, deps.DefaultAccount
	readyItems, waitNum := state.TakeReady(currMS, orderedBacktestFor(deps))

	var err *errs.Error
	for _, item := range readyItems {
		openOds, lock := orderState.GetOpenODs(item.Account)
		lock.Lock()
		allOrders := executionOpenOrders(openOds, deps)
		lock.Unlock()
		for _, job := range item.MainJobs {
			bindBatchJobRuntime(job, deps)
			job.InitBar(allOrders)
		}
		if len(item.InfoJobs) > 0 {
			num1, num2 := 0, 0
			for _, j := range item.InfoJobs {
				bindBatchJobRuntime(j.Job, deps)
				inNum, outNum := strat.GetJobInOutNum(j.Job)
				num1 += inNum
				num2 += outNum
			}
			item.Strategy.OnBatchInfos(item.TimeFrame, item.InfoJobs)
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

func bindBatchJobRuntime(job *strat.StratJob, deps *RuntimeDeps) {
	if job == nil || deps == nil {
		return
	}
	var prices *com.PriceState
	if deps.Market != nil {
		prices = deps.Market.Prices
	}
	job.BindRuntimeMarket(prices, deps.Clock)
}

// InitDataDirAt creates the developer data layout at an explicit directory.
func InitDataDirAt(dataDir string) *errs.Error {
	if dataDir == "" {
		return errs.NewMsg(errs.CodeParamRequired, "-datadir or env `BanDataDir` is required")
	}
	err_ := utils.EnsureDir(dataDir, 0755)
	if err_ != nil {
		return errs.New(errs.CodeIOWriteFail, err_)
	}
	configPath := filepath.Join(dataDir, "config.yml")
	configLocalPath := filepath.Join(dataDir, "config.local.yml")
	if !utils.Exists(configPath) && !utils.Exists(configLocalPath) {
		// dont init config in dataDir if any of config.yml/config.local.yml exist
		err := utils.WriteFile(configPath, configData)
		if err != nil {
			return err
		}
		log.Info("init done", zap.String("p", configPath))
		err = utils.WriteFile(configLocalPath, configLocalData)
		log.Info("init done", zap.String("p", configLocalPath))
		if err != nil {
			return err
		}
	}

	// 初始化语言文件
	for _, lang := range []string{"zh-CN", "en-US"} {
		err := initLangFile(dataDir, lang)
		if err != nil {
			return err
		}
	}

	return nil
}

func initLangFile(dataDir, lang string) *errs.Error {
	langDir := filepath.Join(dataDir, lang)
	err_ := utils.EnsureDir(langDir, 0755)
	if err_ != nil {
		return errs.New(errs.CodeIOWriteFail, err_)
	}

	// 获取对应的嵌入文件系统
	var embedFS embed.FS
	if lang == "zh-CN" {
		embedFS = zhCNData
	} else if lang == "en-US" {
		embedFS = enUSData
	} else {
		return nil // 不支持的语言，跳过
	}

	// 读取嵌入文件系统中的所有文件
	entries, err_ := embedFS.ReadDir(lang)
	if err_ != nil {
		return errs.New(errs.CodeRunTime, err_)
	}

	// 遍历所有文件
	for _, entry := range entries {
		if entry.IsDir() {
			continue // 跳过目录
		}

		fileName := entry.Name()
		sourcePath := path.Join(lang, fileName)
		targetPath := filepath.Join(langDir, fileName)

		// 从嵌入文件系统读取文件内容
		sourceData, err_ := embedFS.ReadFile(sourcePath)
		if err_ != nil {
			log.Warn("failed to read embedded file", zap.String("file", sourcePath), zap.Error(err_))
			continue
		}

		// 对于 messages.json 文件，进行合并更新
		if fileName == "messages.json" {
			if err := syncMessagesFile(targetPath, sourceData); err != nil {
				return err
			}
			continue
		}
		err := utils.WriteFile(targetPath, sourceData)
		if err != nil {
			return err
		}
	}

	return nil
}

// syncMessagesFile merges embedded messages into an existing user file. The
// embedded copy is written only when the user file does not exist; an existing
// file that cannot be read or parsed is kept untouched so user edits are never
// overwritten by a failed merge.
func syncMessagesFile(targetPath string, sourceData []byte) *errs.Error {
	if _, statErr := os.Stat(targetPath); statErr != nil {
		if os.IsNotExist(statErr) {
			return utils.WriteFile(targetPath, sourceData)
		}
		log.Warn("stat messages file fail, keep it", zap.String("file", targetPath), zap.Error(statErr))
		return nil
	}
	if err := mergeMessagesFile(targetPath, sourceData); err != nil {
		log.Warn("merge messages file fail, keep user file", zap.String("file", targetPath), zap.Error(err))
	}
	return nil
}

// mergeMessagesFile 合并更新 messages.json 文件
func mergeMessagesFile(targetPath string, sourceData []byte) *errs.Error {
	// 读取目标文件
	targetData, err_ := os.ReadFile(targetPath)
	if err_ != nil {
		return errs.New(errs.CodeIOReadFail, err_)
	}

	var sourceMap, targetMap map[string]string
	if err := utils2.UnmarshalString(string(sourceData), &sourceMap, utils2.JsonNumDefault); err != nil {
		return errs.New(errs.CodeUnmarshalFail, err)
	}
	if err := utils2.UnmarshalString(string(targetData), &targetMap, utils2.JsonNumDefault); err != nil {
		return errs.New(errs.CodeUnmarshalFail, err)
	}

	updated := false
	for key, value := range sourceMap {
		if _, exists := targetMap[key]; !exists {
			targetMap[key] = value
			updated = true
		}
	}

	if updated {
		newData, err_ := utils2.MarshalString(targetMap)
		if err_ != nil {
			return errs.New(errs.CodeMarshalFail, err_)
		}
		err := utils.WriteFile(targetPath, []byte(newData))
		if err != nil {
			return err
		}
		log.Info("updated messages file", zap.String("file", targetPath))
	}

	return nil
}
