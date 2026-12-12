package strat

import (
	"cmp"
	"fmt"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	ta "github.com/banbox/banta"
	"github.com/spf13/cobra"
	"go.uber.org/zap"
)

// LoadStratJobsWithState loads strategy registries into the runtime's
// strategy state. Both the strategy state and its order state are required.
func LoadStratJobsWithState(strategyState *State, runtimeState *core.State, symbols *orm.Catalog,
	pairs []*orm.Instrument, tfScores map[int32]map[string]float64, orderStates ...*ormo.OrderState) (Warms, map[string][]*ormo.InOutOrder, *errs.Error) {
	if strategyState == nil {
		return nil, nil, errs.NewMsg(core.ErrRunTime, "loading strategy jobs requires the strategy state")
	}
	if len(orderStates) == 0 || orderStates[0] == nil {
		return nil, nil, errs.NewMsg(core.ErrRunTime, "explicit strategy state requires order state")
	}
	if runtimeState == nil {
		runtimeState = strategyState.Core
	}
	if symbols == nil {
		symbols = strategyState.Symbols
	}
	exchange := strategyState.PairUpdateHooks().Exchange
	return loadStratJobsWithExchange(strategyState, runtimeState, symbols, exchange, pairs, tfScores, orderStates...)
}

func loadStratJobsWithExchange(strategyState *State, state *core.State, symbols *orm.Catalog, exchange banexg.BanExchange,
	pairs []*orm.Instrument, tfScores map[int32]map[string]float64, orderStates ...*ormo.OrderState) (Warms, map[string][]*ormo.InOutOrder, *errs.Error) {
	if len(pairs) == 0 || len(tfScores) == 0 {
		return nil, nil, errs.NewMsg(errs.CodeParamRequired, "`pairs` and `tfScores` are required for LoadStratJobs")
	}
	if strategyState == nil {
		return nil, nil, errs.NewMsg(core.ErrRunTime, "loading strategy jobs requires the strategy state")
	}
	strategyState.ensureMaps()
	// The job registry is published through immutable snapshots. Keep the
	// mutable construction phase under the same write lock used by snapshot
	// readers and pair rotation. Readers that already hold the prior snapshot
	// can continue without blocking; readers that observe the dirty bit wait
	// until this complete registry update has finished and then clone a
	// consistent view.
	var pendingShutdown []*StratJob
	pendingUnwatches := make(map[string][]int32)
	lockJobsWriteForState(strategyState)
	defer func() {
		unlockJobsWriteForState(strategyState)
		for _, job := range pendingShutdown {
			if job != nil && job.Strat != nil && job.Strat.OnShutDown != nil {
				job.Strat.OnShutDown(job)
			}
		}
		if callback := strategyState.WsSubUnWatchFunc(); callback != nil && len(pendingUnwatches) > 0 {
			callback(pendingUnwatches)
		}
	}()
	strict := strictBacktestFor(strategyState, state)
	accounts := runtimeAccountsFor(strategyState)
	if runtimeConfigFor(strategyState) == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "explicit strategy state requires runtime config")
	}
	for account := range accounts {
		strategyState.jobsLocked(account)
		strategyState.infoJobsLocked(account)
	}
	if state != nil {
		state.EnsureRuntimeMaps()
	}
	// Each runtime owns these maps, so loading a second runtime cannot
	// overwrite the first runtime's admission and timeframe state.
	var tfSecs map[string]int
	var stgPairTfs map[string]map[int32]string
	if state != nil {
		// Build refresh indexes off to the side, then publish one immutable
		// replacement. Readers never observe a partially populated nested map.
		tfSecs = state.TimeFrameSecondsSnapshot()
		stgPairTfs = state.StrategyTimeFramesSnapshot()
		defer state.ReplaceTimeFrameState(tfSecs, stgPairTfs)
		state.ReplaceOrderMatchTfs(nil)
	} else {
		return nil, nil, errs.NewMsg(core.ErrRunTime, "loading strategy jobs requires the runtime core state")
	}
	strategyState.clearRefineCache()
	resetJobsWithStateLocked(strategyState, state, orderStates...)
	versions := strategyState.versions
	pairTfWarms := make(Warms)
	// 记录每个账户下，每个策略的任务数量，防止超过账户要求数量
	accLimits, maxJobNum := newAccStratLimitsForState(strategyState)
	policies := runtimeConfigFor(strategyState).RunPolicy
	for _, pol := range policies {
		stgy, err := strategyState.NewStrategyChecked(pol)
		if err != nil {
			return nil, nil, err
		}
		polID := pol.ID()
		if stgy == nil {
			return nil, nil, errs.NewMsg(core.ErrRunTime, "strategy %s load fail", polID)
		}
		versions[stgy.Name] = stgy.Version
		stgyMaxNum := pol.MaxPair
		if stgyMaxNum == 0 {
			stgyMaxNum = maxJobNum
		}
		holdNum := 0
		failTfScores := make(map[int32]map[string]float64)
		curPairs, err := getPolicyPairsWithStrategyState(strategyState, state, symbols, exchange, pol, pairs)
		if err != nil {
			return nil, nil, err
		}
		exsList, err := callStratSymbolsWithExchange(strategyState, state, symbols, exchange, stgy, curPairs, tfScores)
		if err != nil {
			return nil, nil, err
		}
		dirt := pol.OdDirt()
		// 旧job允许开单的，先添加计数
		oldAllowOpen := stgy.OrderOnRotation == "open"
		oldAddPairs := make(map[int32]bool)
		for acc := range utils.MapKeys(strategyState.accJobs, strictBacktestFor(strategyState, state)) {
			accJobs := strategyState.accJobs[acc]
			codes := make([]string, 0, len(exsList)/2)
			for _, jobs := range accJobs {
				if job, ok := jobs[polID]; ok {
					snapshot := job.ExecutionSnapshot()
					if snapshot.MaxOpenLong >= 0 || snapshot.MaxOpenShort >= 0 {
						holdNum += 1
						oldAddPairs[job.Ins.ID] = true
						if !accLimits.tryAdd(acc, polID) {
							codes = append(codes, job.Ins.Symbol)
						}
					}
				}
			}
			if len(codes) > 0 {
				log.Error("old job num exceed limit", zap.String("acc", acc), zap.String("strat", polID),
					zap.Strings("pairs", codes))
			}
		}
		for _, exs := range exsList {
			if holdNum >= stgyMaxNum || len(oldAddPairs) >= stgyMaxNum {
				break
			}
			var pairAdded bool
			if oldAllowOpen {
				_, pairAdded = oldAddPairs[exs.ID]
			}
			oldAddPairs[exs.ID] = true
			curStgy := stgy
			scores, _ := tfScores[exs.ID]
			tf := curStgy.pickTimeFrame(exs.Symbol, scores)
			if tf == "" {
				if !pairAdded {
					failTfScores[exs.ID] = scores
				}
				continue
			}
			jobType := jobForbidType(strategyState, exs.ID, tf, polID)
			if jobType > 0 {
				if jobType > 1 && !pairAdded {
					// 任务禁止，但增加占位
					holdNum += 1
					for acc := range utils.MapKeys(accounts, strict) {
						cfg := accounts[acc]
						if cfg.NoTrade {
							continue
						}
						accLimits.tryAdd(acc, polID)
					}
				}
				continue
			}
			if err := checkBacktestTradingMarket(state, symbols, exs); err != nil {
				return nil, nil, err
			}
			items, ok := strategyState.pairStrats[exs.ID]
			if !ok {
				items = make(map[string]*TradeStrat)
				strategyState.pairStrats[exs.ID] = items
			}
			if _, ok = items[polID]; ok {
				// 当前pair+stratID已有任务，跳过
				newAdd := 0
				newAdd, err = markStratJobWithState(strategyState, tf, polID, exs, dirt, accLimits)
				if err != nil {
					return nil, nil, err
				}
				if newAdd > 0 {
					holdNum += 1
				}
				continue
			}
			// Check for proprietary parameters of the current target and reinitialize the strategy
			// 检查有当前标的专有参数，重新初始化策略
			if curPol, isDiff := pol.PairDup(strategyState.marketLabel(exs), exs.Symbol); isDiff {
				curStgy, err = strategyState.NewStrategyChecked(curPol)
				if err != nil {
					return nil, nil, err
				}
				if curStgy == nil {
					return nil, nil, errs.NewMsg(core.ErrRunTime, "strategy %s load fail", polID)
				}
			}
			items[polID] = curStgy
			holdNum += 1
			// 初始化BarEnv
			env := initBarEnvWithState(strategyState, state, exs, tf)
			if err := ensureStratJobWithExchange(strategyState, state, exchange, curStgy, tf, exs, env, dirt, pairTfWarms.Update, accLimits, symbols); err != nil {
				return nil, nil, err
			}
		}
		printFailTfScores(strategyState, polID, failTfScores)
	}
	var envKeys = make(map[EnvKey]bool)
	// 对AccJobs中，当前禁止开单的job，如果无入场订单，则删除job
	accExitOds := make(map[string][]*ormo.InOutOrder)
	exitJobs := make(map[*StratJob]bool)
	exitPairs := make(map[int32]bool) // 不再监听的品种
	newPairs := make(map[int32]bool)  // 继续监听的品种
	pairTfs := make(Warms)
	holdPosition := true
	if cfg := runtimeConfigFor(strategyState); cfg != nil && cfg.PairMgr != nil {
		holdPosition = cfg.PairMgr.PosOnRotation != "close"
	}
	for acc := range utils.MapKeys(strategyState.accJobs, strict) {
		jobs := strategyState.accJobs[acc]
		exitOds := make([]*ormo.InOutOrder, 0, 4)
		for envKey := range orderedEnvKeys(strategyState, jobs, strict) {
			envJobs := jobs[envKey]
			resJobs := make(map[string]*StratJob)
			for name := range utils.MapKeys(envJobs, strict) {
				job := envJobs[name]
				snapshot := job.ExecutionSnapshot()
				if snapshot.MaxOpenLong == -1 && snapshot.MaxOpenShort == -1 {
					// disable open order
					if snapshot.EnteredNum > 0 && holdPosition {
						// 有未平仓订单，继续跟踪
						resJobs[name] = job
					} else {
						// 立刻平仓
						pendingShutdown = append(pendingShutdown, job)
						for msgType, pairs := range unRegWsJobLockedWithState(strategyState, job) {
							pendingUnwatches[msgType] = append(pendingUnwatches[msgType], pairs...)
						}
						exitJobs[job] = true
						exitPairs[job.Ins.ID] = true
						if jobHasOutstandingOrders(job) || len(snapshot.LongOrders) > 0 || len(snapshot.ShortOrders) > 0 {
							job.SetPairRemovalPending(true)
							resJobs[name] = job
							exitOds = append(exitOds, snapshot.LongOrders...)
							exitOds = append(exitOds, snapshot.ShortOrders...)
						}
					}
				} else {
					// 可以继续开单
					resJobs[name] = job
					newPairs[job.Ins.ID] = true
				}
			}
			if len(resJobs) > 0 {
				jobs[envKey] = resJobs
				hasLiveJob := false
				pair, tf := envKey.Sid, envKey.TF
				if _, ok := tfSecs[tf]; !ok {
					tfSecs[tf] = utils2.TFToSecs(tf)
				}
				for name := range utils.MapKeys(resJobs, strict) {
					j := resJobs[name]
					if j.PairRemovalPending() {
						continue
					}
					hasLiveJob = true
					subMap, ok := stgPairTfs[j.Strat.Name]
					if !ok {
						subMap = make(map[int32]string)
						stgPairTfs[j.Strat.Name] = subMap
					}
					subMap[pair] = tf
					if len(j.Strat.WsSubs) > 0 {
						if err := regWsJobLockedWithState(strategyState, j); err != nil {
							return nil, nil, err
						}
					}
					matchTf := strategyState.refineTimeFrame(j.Strat.Name, tf)
					pairTfs.Update(pair, matchTf, 0)
				}
				if hasLiveJob {
					envKeys[envKey] = true
					pairTfs.Update(pair, tf, 0)
				}
			} else {
				delete(jobs, envKey)
			}
		}
		if len(exitOds) > 0 {
			accExitOds[acc] = exitOds
		}
	}
	for p := range exitPairs {
		if _, ok := newPairs[p]; ok {
			delete(exitPairs, p)
		}
	}
	if len(exitPairs) > 0 {
		keys := make([]string, 0, len(exitPairs))
		for sid := range exitPairs {
			keys = append(keys, strategyState.symbolLabel(sid))
		}
		sort.Strings(keys)
		log.Info("exit pairs", zap.Int("num", len(keys)), zap.Strings("arr", keys))
	}
	setAdmissionSnapshot(state, newPairs)
	// 从AccInfoJobs中移除已取消的项
	if lockErr := pruneAccInfoJobs(strategyState, state, symbols, exitJobs, pairTfs, envKeys, tfSecs, strict); lockErr != nil {
		return nil, nil, lockErr
	}
	// Ensure that all pairs and TFs are recorded in the returned data to prevent them from being removed by the data subscriber
	// 确保所有pair、tf都在返回的中有记录，防止被数据订阅端移除
	for _, pairMap := range stgPairTfs {
		for pair, tf := range pairMap {
			pairTfs.Update(pair, tf, 0)
		}
	}
	// Remove useless items from PairStrats
	// 从PairStrats中删除无用的项
	for pair, stgMap := range strategyState.pairStrats {
		for name := range stgMap {
			if pairMap, ok := stgPairTfs[name]; ok {
				if _, ok = pairMap[pair]; ok {
					continue
				}
			}
			delete(stgMap, name)
		}
	}
	// Remove useless items from Envs
	// 从Envs中删除无用的项
	for _, envKey := range strategyState.EnvKeys() {
		if _, ok := envKeys[envKey]; !ok {
			strategyState.DeleteEnv(envKey)
			strategyState.tmpEnvLock.Lock()
			delete(strategyState.tmpEnvs, envKey)
			strategyState.tmpEnvLock.Unlock()
		}
	}
	// 从pairTfs中确认哪些要恢复
	for pair, tfMap := range pairTfs {
		rawTfMap, ok := pairTfWarms[pair]
		if !ok {
			continue
		}
		for tf := range tfMap {
			rawNum, ok2 := rawTfMap[tf]
			if ok2 {
				tfMap[tf] = rawNum
			}
		}
	}
	return pairTfs, accExitOds, nil
}

// ExitStratJobsWithState shuts down strategy callbacks owned by one runtime.
// A nil state owns no jobs.
func ExitStratJobsWithState(strategyState *State) {
	if strategyState == nil {
		return
	}
	for _, job := range strategyState.CollectJobs() {
		if job == nil || job.Strat == nil {
			continue
		}
		if job.Strat.OnShutDown != nil {
			job.Strat.OnShutDown(job)
		}
		unRegWsJobWithState(strategyState, job)
	}
	strategyState.cacheMu.Lock()
	strats := make([]*TradeStrat, 0, len(strategyState.cacheStrats))
	for _, stg := range strategyState.cacheStrats {
		strats = append(strats, stg)
	}
	strategyState.cacheMu.Unlock()
	for _, stg := range strats {
		if stg.OnStratExit != nil {
			stg.OnStratExit()
		}
	}
}

func callStratSymbolsWithExchange(strategyState *State, state *core.State, symbols *orm.Catalog, exchange banexg.BanExchange,
	stgy *TradeStrat, curPairs []*orm.Instrument, tfScores map[int32]map[string]float64) ([]*orm.Instrument, *errs.Error) {
	if stgy.OnSymbols == nil {
		return curPairs, nil
	}
	// OnSymbols works on pair names: the symbol, or `label@symbol` when several markets list that symbol.
	names := make([]string, 0, len(curPairs))
	byName := make(map[string]*orm.Instrument, len(curPairs))
	for _, ins := range curPairs {
		name := strategyState.pairName(ins)
		names = append(names, name)
		byName[name] = ins
	}
	modified := stgy.OnSymbols(names)
	adds, removes := utils.GetAddsRemoves(modified, names)
	if len(adds) > 0 || len(removes) > 0 {
		log.Info("strategy change symbols", zap.String("strat", stgy.Name),
			zap.Int("add", len(adds)), zap.Int("remove", len(removes)))
		if len(adds) > 0 {
			var labels []string
			if stgy.Policy != nil && strategyState.ConfigView() != nil {
				labels = strategyState.ConfigView().PolicyMarkets(stgy.Policy)
			}
			newPairs := make([]*orm.Instrument, 0, len(adds))
			for _, name := range adds {
				items, err := strategyState.resolveNames(symbols, []string{name}, labels)
				if err != nil {
					return nil, err
				}
				for _, exs := range items {
					key := strategyState.pairName(exs)
					if _, ok := byName[key]; ok {
						continue
					}
					byName[key] = exs
					if key != name {
						modified = append(modified, key)
					}
					if _, ok := tfScores[exs.ID]; !ok {
						newPairs = append(newPairs, exs)
						enableAdmissionPair(state, exs.ID)
					}
				}
			}
			if len(newPairs) > 0 {
				pairTfScores, err := calcPairTfScoresForRuntime(strategyState, symbols, exchange, newPairs)
				if err != nil {
					return nil, err
				}
				for sid, scores := range pairTfScores {
					tfScores[sid] = scores
				}
			}
		}
	}
	res := make([]*orm.Instrument, 0, len(modified))
	seen := make(map[int32]bool, len(modified))
	for _, name := range modified {
		exs := byName[name]
		if exs == nil {
			// a name the strategy returned in another spelling than the one it was given
			items, err := symbols.ResolveNames([]string{name}, nil, strategyState.quotePrefs()...)
			if err != nil {
				return nil, err
			}
			for _, item := range items {
				if !seen[item.ID] {
					seen[item.ID] = true
					res = append(res, item)
				}
			}
			continue
		}
		if !seen[exs.ID] {
			seen[exs.ID] = true
			res = append(res, exs)
		}
	}
	return res, nil
}

func printFailTfScores(state *State, stratName string, pairTfScores map[int32]map[string]float64) {
	if len(pairTfScores) == 0 {
		return
	}
	lines := make([]string, 0, len(pairTfScores))
	for sid, tfScores := range pairTfScores {
		pair := state.pairNameOf(sid)
		if len(tfScores) == 0 {
			lines = append(lines, fmt.Sprintf("%v: ", pair))
			continue
		}
		scoreStrs := make([]string, 0, len(pairTfScores))
		for tf_, score := range tfScores {
			scoreStrs = append(scoreStrs, fmt.Sprintf("%v: %.3f", tf_, score))
		}
		lines = append(lines, fmt.Sprintf("%v: %v", pair, strings.Join(scoreStrs, ", ")))
	}
	// A dropped pair shrinks the universe the user configured: make it visible.
	log.Warn(fmt.Sprintf("%v: %d pairs get no job, their K-line score is below min_tf_score (set `run_policy[].min_tf_score: 0` to keep them): \n%v",
		stratName, len(pairTfScores), strings.Join(lines, "\n")))
}

func initBarEnv(exs *orm.Instrument, tf string) *ta.BarEnv {
	return initBarEnvWithState(nil, nil, exs, tf)
}

// Historical K-line feeds use an unqualified symbol name as their key, so a K-line reference must be the instrument
// its symbol names on the runtime's venue: the same symbol of another scope would be merged into that feed. A
// reference of another market type must also be known to the catalog.
func checkHistoricalReferenceSubscriptions(state *core.State, symbols *orm.Catalog, subs []*DataSub) *errs.Error {
	if state == nil || !state.IsBacktest() || symbols == nil {
		return nil
	}
	for _, sub := range subs {
		if sub == nil || sub.Ins == nil || orm.NormalizeSeriesSource(sub.Source) != orm.SeriesSourceKline {
			continue
		}
		ref := sub.Ins
		selected, _ := symbols.Resolve(ref.Symbol)
		if selected == nil {
			// outside the runtime's markets: the instrument its venue knows by that symbol
			selected = symbols.ResolveVenue(symbols.VenueOf(ref), ref.Symbol)
		}
		if selected == nil {
			if ref.Kind == "" || marketsAccept(symbols, ref) {
				continue
			}
		} else if ref.ID <= 0 || selected.ID == ref.ID {
			continue
		}
		return errs.NewMsg(core.ErrInvalidSymbol, "reference symbol %q is ambiguous across scopes", ref.Symbol)
	}
	return nil
}

// marketsAccept reports whether an instrument is of a kind one of the runtime's markets takes (its instrument
// filter), whether or not the catalog knows it. A catalog without markets accepts everything.
func marketsAccept(symbols *orm.Catalog, exs *orm.Instrument) bool {
	markets := symbols.Markets()
	if markets.Len() == 0 {
		return true
	}
	for _, market := range markets.List() {
		if market.Accepts(exs.Asset, exs.Kind, exs.Quote, exs.Settle) {
			return true
		}
	}
	return false
}

// checkBacktestTradingMarket rejects a trading instrument that no market of the runtime lists: it can only be
// read as an auxiliary data subscription.
func checkBacktestTradingMarket(state *core.State, symbols *orm.Catalog, exs *orm.Instrument) *errs.Error {
	if state == nil || !state.IsBacktest() || symbols == nil || exs == nil || exs.Kind == "" ||
		marketsAccept(symbols, exs) {
		return nil
	}
	return errs.NewMsg(core.ErrBadConfig, "trading symbol %q (%s) is not an instrument of markets %s; use an auxiliary data subscription for reference prices",
		exs.Symbol, exs.Kind, strings.Join(symbols.Markets().Labels(), ", "))
}

func initBarEnvWithState(strategyState *State, state *core.State, exs *orm.Instrument, tf string) *ta.BarEnv {
	if strategyState == nil {
		// No registry to publish into: the caller gets a private environment.
		return newBarEnvForState(nil, state, exs, tf)
	}
	strategyState.ensureMaps()
	envKey := Key(exs, tf)
	env, ok := strategyState.Env(envKey)
	if !ok {
		env = newBarEnvForState(strategyState, state, exs, tf)
		strategyState.SetEnv(envKey, env)
	}
	return env
}

func newBarEnvForState(strategyState *State, state *core.State, exs *orm.Instrument, tf string) *ta.BarEnv {
	// the environment carries the label of the instrument's market ("" outside every market)
	var label string
	if strategyState != nil {
		label = strategyState.Symbols.MarketLabel(exs)
	}
	env, err := ta.NewBarEnv(exs.Scope, label, exs.Symbol, tf)
	if err != nil {
		panic(err)
	}
	env.MaxCache = 1500
	if strategyState != nil && strategyState.Core != nil && strategyState.Core.NumTaCache() > 0 {
		env.MaxCache = strategyState.Core.NumTaCache()
	} else if state != nil && state.NumTaCache() > 0 {
		env.MaxCache = state.NumTaCache()
	}
	env.Data.Store("sid", int64(exs.ID))
	return env
}

func markStratJobWithState(strategyState *State, tf, polID string, exs *orm.Instrument, dirt int, accLimits accStratLimits) (int, *errs.Error) {
	if strategyState == nil {
		return 0, errs.NewMsg(core.ErrRunTime, "strategy state is required")
	}
	strategyState.ensureMaps()
	envKey := Key(exs, tf)
	newAdd := 0
	for acc := range utils.MapKeys(strategyState.accJobs, strictBacktestFor(strategyState, nil)) {
		jobs := strategyState.accJobs[acc]
		envJobs, ok := jobs[envKey]
		if !ok {
			// 对于多账户且品种数不一样时，忽略未配置的账户
			log.Info("AccJobs not found, skip", zap.String("acc", acc), zap.String("env", envKey.String(strategyState)))
			continue
		}
		job, ok := envJobs[polID]
		if !ok {
			log.Info("StratJob not found, skip", zap.String("acc", acc), zap.String("env", envKey.String(strategyState)),
				zap.String("strat", polID))
			continue
		}
		snapshot := job.ExecutionSnapshot()
		if snapshot.MaxOpenShort >= 0 || snapshot.MaxOpenLong >= 0 {
			// 已事先允许，跳过避免重复计数
			continue
		}
		if accLimits.tryAdd(acc, polID) {
			newAdd += 1
			maxLong, maxShort := job.Strat.EachMaxLong, job.Strat.EachMaxShort
			if dirt == core.OdDirtShort {
				maxLong = -1
			} else if dirt == core.OdDirtLong {
				maxShort = -1
			}
			job.SetOpenLimits(maxLong, maxShort)
		}
	}
	return newAdd, nil
}

func ensureStratJobWithRuntimeState(strategyState *State, state *core.State, stgy *TradeStrat, tf string, exs *orm.Instrument, env *ta.BarEnv, dirt int,
	logWarm func(sid int32, tf string, num int), accLimits accStratLimits, symbols *orm.Catalog) {
	ensureStratJobWithExchange(strategyState, state, nil, stgy, tf, exs, env, dirt, logWarm, accLimits, symbols)
}

func ensureStratJobWithExchange(strategyState *State, state *core.State, exchange banexg.BanExchange, stgy *TradeStrat, tf string, exs *orm.Instrument, env *ta.BarEnv, dirt int,
	logWarm func(sid int32, tf string, num int), accLimits accStratLimits, symbols *orm.Catalog) *errs.Error {
	publish, cancel, err := prepareStratJobsWithExchange(strategyState, state, exchange, stgy, tf, exs, env, dirt, logWarm, accLimits, symbols)
	if err != nil {
		cancel()
		return err
	}
	publish()
	return nil
}

func prepareStratJobsWithExchange(strategyState *State, state *core.State, exchange banexg.BanExchange, stgy *TradeStrat, tf string, exs *orm.Instrument, env *ta.BarEnv, dirt int,
	logWarm func(sid int32, tf string, num int), accLimits accStratLimits, symbols *orm.Catalog) (publish, cancel func(), err *errs.Error) {
	if strategyState == nil {
		return nil, func() {}, errs.NewMsg(core.ErrRunTime, "strategy state is required")
	}
	if exchange == nil {
		// the venue of the instrument's market
		exchange = strategyState.exchangeOf(exs)
	}
	// the jobs of one pass share one runtime context (prices are attached when the trader binds them)
	jobRT := &jobRuntime{state: strategyState, core: runtimeCoreFor(strategyState, state), clock: strategyState.Clock,
		symbols: symbols, exchange: exchange}
	market := strategyState.marketOf(exs)
	strategyState.ensureMaps()
	envKey := Key(exs, tf)
	type preparedJob struct {
		account   string
		job       *StratJob
		allowOpen bool
		subs      []*DataSub
	}
	var prepared []preparedJob
	var started []*StratJob
	cancel = func() {
		if stgy.OnShutDown != nil {
			for _, job := range slices.Backward(started) {
				stgy.OnShutDown(job)
			}
		}
	}
	maxLong, maxShort := stgy.EachMaxLong, stgy.EachMaxShort
	if dirt == core.OdDirtShort {
		maxLong = -1
	} else if dirt == core.OdDirtLong {
		maxShort = -1
	}
	for account := range utils.MapKeys(strategyState.accJobs, strictBacktestFor(strategyState, state)) {
		if market != nil && !market.TradedBy(account) {
			// jobs are per (policy, market, instrument, timeframe, account): this account is bound to another venue
			continue
		}
		allowOpen := accLimits.tryAdd(account, stgy.Name)
		job, ok := strategyState.accJobs[account][envKey][stgy.Name]
		if !ok {
			if !allowOpen {
				continue
			}
			job = &StratJob{
				Strat:         stgy,
				Env:           env,
				Ins:           exs,
				TimeFrame:     tf,
				Account:       account,
				TPMaxs:        make(map[int64]float64),
				CloseLong:     true,
				CloseShort:    true,
				ExgStopLoss:   true,
				ExgTakeProfit: true,
				rt:            jobRT,
			}
			job.DataHub = newJobDataHub(job)
			if stgy.OnStartUp != nil {
				stgy.OnStartUp(job)
				started = append(started, job)
			}
		} else {
			// an existing job keeps its prices; the rest of its context follows this pass
			if job.rt == nil || job.rt.prices == nil {
				job.rt = jobRT
			} else {
				rebound := *jobRT
				rebound.prices = job.rt.prices
				job.rt = &rebound
			}
			if job.DataHub != nil {
				job.DataHub.raiseMinCache(job.defaultDataHubLimit())
			}
		}
		var subs []*DataSub
		if stgy.OnPairInfos != nil || stgy.OnDataSubs != nil {
			limits := job.ExecutionSnapshot()
			if allowOpen {
				job.SetOpenLimits(maxLong, maxShort)
			}
			subs = CollectDataSubs(job)
			if ok && allowOpen {
				job.SetOpenLimits(limits.MaxOpenLong, limits.MaxOpenShort)
			}
		}
		if err := checkHistoricalReferenceSubscriptions(jobRT.core, symbols, subs); err != nil {
			return nil, cancel, err
		}
		for _, sub := range subs {
			if sub.Source == orm.SeriesSourceDerived && stgy.OnData == nil {
				return nil, cancel, errs.NewMsg(core.ErrBadConfig, "%s: derived subscriptions require OnData", stgy.Name)
			}
		}
		prepared = append(prepared, preparedJob{account: account, job: job, allowOpen: allowOpen, subs: subs})
	}
	publish = func() {
		logWarm(exs.ID, tf, stgy.WarmupNum)
		if stgy.Policy != nil && stgy.Policy.RefineTF == nil && stgy.RefineTF != nil {
			stgy.Policy.RefineTF = stgy.RefineTF
		}
		if stgy != nil {
			if stgy.Policy != nil && stgy.Policy.RefineTF != nil {
				strategyState.setStrategyRefineDefault(stgy.Name, stgy.Policy.RefineTF)
			} else if stgy.RefineTF != nil {
				strategyState.setStrategyRefineDefault(stgy.Name, stgy.RefineTF)
			}
		}
		matchTf := strategyState.refineTimeFrame(stgy.Name, tf)
		if matchTf != tf {
			logWarm(exs.ID, matchTf, 0)
		}
		if jobRT.core != nil {
			jobRT.core.EnsureRuntimeMaps()
			jobRT.core.SetOrderMatchEnabled(matchTf, true)
		}
		for _, item := range prepared {
			account, job, subs := item.account, item.job, item.subs
			jobs := strategyState.accJobs[account]
			envJobs := jobs[envKey]
			if envJobs == nil {
				envJobs = make(map[string]*StratJob)
				jobs[envKey] = envJobs
			}
			envJobs[stgy.Name] = job
			if item.allowOpen {
				job.SetOpenLimits(maxLong, maxShort)
			}
			// Load subscription information for other targets
			// 加载订阅其他标的信息
			if stgy.OnPairInfos != nil || stgy.OnDataSubs != nil {
				if job.DataHub != nil {
					job.DataHub.Configure(subs)
				}
				hasInfoSubs := false
				hasCustomInfoSubs := false
				for _, sub := range subs {
					if sub != nil && sub.Ins != nil && sub.Ins.ID > 0 {
						hasInfoSubs = true
						if orm.NormalizeSeriesSource(sub.Source) != orm.SeriesSourceKline {
							hasCustomInfoSubs = true
						}
					}
				}
				hasSideInputHandler := stgy.OnData != nil || stgy.OnInfoBar != nil ||
					stgy.BatchInfo && stgy.OnBatchInfos != nil ||
					(!hasCustomInfoSubs && (stgy.OnBar != nil || stgy.BatchInOut && stgy.OnBatchJobs != nil))
				if hasInfoSubs && !hasSideInputHandler {
					panic(fmt.Sprintf("%s: side-input subscriptions require `OnData`, `OnInfoBar`, or `BatchInfo` + `OnBatchInfos`", stgy.Name))
				}
				func() {
					lockInfoJobsWrite(strategyState)
					defer unlockInfoJobsWrite(strategyState)
					infoJobs := strategyState.infoJobsLocked(account)
					jobKey := JobKey{Strat: stgy.Name, Sid: exs.ID, TF: tf}
					if job.derivedSubs.Load() != nil {
						for key, items := range infoJobs {
							if strings.HasPrefix(key, orm.SeriesSourceDerived+":") || job.HiddenDataSub(key) {
								if items[jobKey] == job {
									delete(items, jobKey)
								}
							}
						}
					}
					var derived *derivedJobSubs
					for _, sub := range subs {
						if bound, ok := sub.Derived.(*DerivedSubscription); ok {
							if derived == nil {
								derived = &derivedJobSubs{make(map[string]*DerivedSubscription), make(map[string]bool)}
							}
							derived.byDeclaration[bound.declarationID] = bound
						}
					}
					if derived != nil {
						for _, sub := range subs {
							if sub.Hidden {
								derived.hidden[sub.Key().String()] = true
							}
						}
						strategyState.derivedDirty.Store(true)
					}
					job.derivedSubs.Store(derived)
					for _, s := range subs {
						if s == nil || s.Ins == nil || (s.Ins.ID <= 0 && s.Source != orm.SeriesSourceDerived) {
							continue
						}
						hasInfoSubs = true
						if orm.NormalizeSeriesSource(s.Source) == orm.SeriesSourceKline {
							initBarEnvWithState(strategyState, state, s.Ins, s.TimeFrame)
							logWarm(s.Ins.ID, s.TimeFrame, s.WarmupNum)
						}
						subKey := s.Key().String()
						items, ok := infoJobs[subKey]
						if !ok {
							items = make(map[JobKey]*StratJob)
							infoJobs[subKey] = items
						}
						// 这里需要stratID+pair作为键，否则多个品种订阅同一个额外品种数据时，只记录了最后一个
						items[jobKey] = job
					}
				}()
			}
		}
	}
	return publish, cancel, nil
}

/*
将jobs的MaxOpenLong,MacOpenShort都置为-1，禁止开单，并更新附加订单
*/

func resetJobsWithState(strategyState *State, state *core.State, orderStates ...*ormo.OrderState) {
	if strategyState == nil {
		return
	}
	strategyState.ensureMaps()
	lockJobsWriteForState(strategyState)
	defer unlockJobsWriteForState(strategyState)
	resetJobsWithStateLocked(strategyState, state, orderStates...)
}

// resetJobsWithStateLocked is the construction-phase variant used by a
// registry reload that already owns jobsMu.
func resetJobsWithStateLocked(strategyState *State, state *core.State, orderStates ...*ormo.OrderState) {
	if strategyState == nil {
		return
	}
	strategyState.ensureMaps()
	var orderState *ormo.OrderState
	if len(orderStates) > 0 {
		orderState = orderStates[0]
	}
	accounts := runtimeAccountsFor(strategyState)
	strict := strictBacktestFor(strategyState, state)
	for account := range utils.MapKeys(accounts, strict) {
		cfg := accounts[account]
		if cfg.NoTrade {
			continue
		}
		openOds, lock := orderState.GetOpenODs(account)
		lock.Lock()
		odList := rotationOpenOrderViewWithStrict(openOds, strict)
		lock.Unlock()
		accJobs := strategyState.jobsLocked(account)
		for envKey := range orderedEnvKeys(strategyState, accJobs, strict) {
			jobs := accJobs[envKey]
			for name := range utils.MapKeys(jobs, strict) {
				job := jobs[name]
				job.InitBar(odList)
				snapshot := job.ExecutionSnapshot()
				if job.Strat.OrderOnRotation != "open" || snapshot.OrderNum == 0 {
					job.SetOpenLimits(-1, -1)
				} else {
					enableAdmissionPair(state, job.Ins.ID)
				}
			}
		}
	}
}

func jobHasOutstandingOrders(job *StratJob) bool {
	if job == nil {
		return false
	}
	snapshot := job.ExecutionSnapshot()
	if snapshot.EnteredNum > 0 {
		return true
	}
	seen := make(map[*ormo.InOutOrder]struct{}, len(snapshot.LongOrders)+len(snapshot.ShortOrders))
	for _, orders := range [][]*ormo.InOutOrder{snapshot.LongOrders, snapshot.ShortOrders} {
		for _, od := range orders {
			if od == nil {
				continue
			}
			if _, ok := seen[od]; ok {
				continue
			}
			seen[od] = struct{}{}
			if od.Status < ormo.InOutStatusFullExit {
				return true
			}
			if od.Enter != nil && od.Exit != nil &&
				od.Enter.Filled-od.Exit.Filled > core.AmtDust {
				return true
			}
		}
	}
	return false
}

// FinalizePairRotation removes disabled jobs after their requested exits have
// reached a terminal state. Until then they remain in AccJobs so order events
// can still be routed to the owning strategy instance.
func FinalizePairRotation(strategyState *State, coreStates ...*core.State) {
	if strategyState == nil {
		return
	}
	strategyState.ensureMaps()
	if !strategyState.hasPendingPairRemoval() {
		return
	}
	var coreState *core.State
	if len(coreStates) > 0 {
		coreState = coreStates[0]
	}
	if coreState == nil {
		coreState = strategyState.Core
	}
	var pairTfs map[string]map[int32]string
	if coreState != nil {
		coreState.EnsureRuntimeMaps()
		pairTfs = coreState.StrategyTimeFramesSnapshot()
		defer coreState.ReplaceTimeFrameState(coreState.TimeFrameSecondsSnapshot(), pairTfs)
	}
	finalizedPairs := make(map[int32]struct{})
	lockJobsWriteForState(strategyState)
	defer unlockJobsWriteForState(strategyState)
	for account, jobs := range strategyState.accJobs {
		for envKey, envJobs := range jobs {
			for name, job := range envJobs {
				if job == nil || !job.PairRemovalPending() || jobHasOutstandingOrders(job) {
					continue
				}
				strategyState.removeDerivedJob(account, job)
				delete(envJobs, name)
				if job.Ins != nil {
					if items := strategyState.pairStrats[job.Ins.ID]; items != nil && items[name] == job.Strat {
						delete(items, name)
						if len(items) == 0 {
							delete(strategyState.pairStrats, job.Ins.ID)
						}
					}
					if pairMap := pairTfs[name]; pairMap != nil {
						delete(pairMap, job.Ins.ID)
						if len(pairMap) == 0 {
							delete(pairTfs, name)
						}
					}
					finalizedPairs[job.Ins.ID] = struct{}{}
				}
			}
			if len(envJobs) == 0 {
				delete(jobs, envKey)
			}
		}
		if len(jobs) == 0 {
			delete(strategyState.accJobs, account)
		}
	}
	for pair := range finalizedPairs {
		used := false
		for _, pairs := range pairTfs {
			if _, ok := pairs[pair]; ok {
				used = true
				break
			}
		}
		if !used && coreState != nil {
			setAdmissionPair(coreState, pair, false)
		}
	}
}

// hasPendingPairRemoval reports whether any job awaits removal (a rotated-out pair). It reads the registry under
// the read lock so the common order-event path neither dirties the registry snapshot nor takes the write lock.
func (s *State) hasPendingPairRemoval() bool {
	s.jobsMu.RLock()
	defer s.jobsMu.RUnlock()
	for _, jobs := range s.accJobs {
		for _, envJobs := range jobs {
			for _, job := range envJobs {
				if job != nil && job.PairRemovalPending() {
					return true
				}
			}
		}
	}
	return false
}

func admissionPairs(state *core.State) []int32 {
	return state.AdmissionPairs()
}

func enableAdmissionPair(state *core.State, sid int32) {
	state.SetAdmissionPair(sid, true)
}

func setAdmissionPair(state *core.State, sid int32, enabled bool) {
	state.SetAdmissionPair(sid, enabled)
}

func setAdmissionSnapshot(state *core.State, active map[int32]bool) {
	state.SetAdmissionSnapshot(active)
}

func rotationOpenOrderViewWithStrict(orders map[int64]*ormo.InOutOrder, strict bool) []*ormo.InOutOrder {
	result := utils2.ValsOfMap(orders)
	if strict {
		slices.SortFunc(result, func(a, b *ormo.InOutOrder) int {
			if order := cmp.Compare(a.RealEnterMS(), b.RealEnterMS()); order != 0 {
				return order
			}
			return cmp.Compare(a.ID, b.ID)
		})
	}
	return result
}

// RegisterWsJob adds one job's websocket subscriptions to an explicit state.
// It is the public registration boundary for runtime-owned fixtures and
// integrations that already have a fully constructed StratJob.
func RegisterWsJob(strategyState *State, job *StratJob) *errs.Error {
	return regWsJobWithState(strategyState, job)
}

func regWsJobWithState(strategyState *State, j *StratJob) *errs.Error {
	if strategyState == nil {
		return errs.NewMsg(core.ErrRunTime, "strategy state is required to register websocket jobs")
	}
	strategyState.ensureMaps()
	lockJobsWriteForState(strategyState)
	defer unlockJobsWriteForState(strategyState)
	return regWsJobLockedWithState(strategyState, j)
}

func regWsJobLockedWithState(strategyState *State, j *StratJob) *errs.Error {
	if strategyState == nil {
		return errs.NewMsg(core.ErrRunTime, "strategy state is required to register websocket jobs")
	}
	strategyState.ensureMaps()
	for msgType, subPairs := range j.Strat.WsSubs {
		if _, ok := core.WsSubMap[msgType]; !ok {
			return errs.NewMsg(errs.CodeRunTime, "WsSubs.%s for %s is invalid", msgType, j.Strat.Name)
		}
		if msgType == core.WsSubDepth && j.Strat.OnWsDepth == nil {
			continue
		}
		if msgType == core.WsSubTrade && j.Strat.OnWsTrades == nil {
			continue
		}
		if msgType == core.WsSubKLine && j.Strat.OnWsKline == nil {
			continue
		}
		pairMap, ok := strategyState.wsSubJobs[msgType]
		if !ok {
			pairMap = make(map[int32]map[*StratJob]bool)
			strategyState.wsSubJobs[msgType] = pairMap
		}
		sids, err := strategyState.wsSubSids(j, subPairs)
		if err != nil {
			return err
		}
		for _, sid := range sids {
			jobMap, ok := pairMap[sid]
			if !ok {
				jobMap = make(map[*StratJob]bool)
				pairMap[sid] = jobMap
			}
			jobMap[j] = true
		}
	}
	return nil
}

// wsSubSids resolves the comma separated pair names of one WsSubs entry for a job: `_cur_` or empty is the job's
// own instrument; any other name is read in the job's market first (see State.refInstrument).
func (s *State) wsSubSids(j *StratJob, subPairs string) ([]int32, *errs.Error) {
	var sids []int32
	for _, name := range strings.Split(subPairs, ",") {
		name = strings.TrimSpace(name)
		if name == "_cur_" || name == "" {
			if j.Ins != nil {
				sids = append(sids, j.Ins.ID)
			}
			continue
		}
		ins, err := s.refInstrument(j.Ins, name, "")
		if err != nil {
			return nil, err
		}
		sids = append(sids, ins.ID)
	}
	return sids, nil
}

func unRegWsJobWithState(strategyState *State, j *StratJob) {
	if strategyState == nil {
		return
	}
	strategyState.ensureMaps()
	lockJobsWriteForState(strategyState)
	unwatches := unRegWsJobLockedWithState(strategyState, j)
	callback := strategyState.WsSubUnWatchFunc()
	unlockJobsWriteForState(strategyState)
	if callback != nil && len(unwatches) > 0 {
		callback(unwatches)
	}
}

func unRegWsJobLockedWithState(strategyState *State, j *StratJob) map[string][]int32 {
	if strategyState == nil {
		return nil
	}
	strategyState.ensureMaps()
	unwatches := make(map[string][]int32)
	for msgType, subPairs := range j.Strat.WsSubs {
		pairMap, ok := strategyState.wsSubJobs[msgType]
		if !ok {
			continue
		}
		sids, err := strategyState.wsSubSids(j, subPairs)
		if err != nil {
			continue
		}
		var removes []int32
		for _, sid := range sids {
			if jobMap, ok := pairMap[sid]; ok {
				delete(jobMap, j)
				if len(jobMap) == 0 {
					removes = append(removes, sid)
				}
			}
		}
		if len(removes) > 0 {
			unwatches[msgType] = removes
		}
	}
	return unwatches
}

func strategyStorage(symbols *orm.Catalog) *orm.Storage {
	if symbols == nil {
		return nil
	}
	return symbols.Storage()
}

// getPolicyPairsWithStrategyState applies policy filters using the strategy
// state's immutable configuration and clock. pairs are the instruments of the runtime; `run_policy[].pairs`
// replaces them with the instruments those names mean in the policy's markets.
func getPolicyPairsWithStrategyState(strategyState *State, state *core.State, symbols *orm.Catalog,
	exchange banexg.BanExchange, pol *config.RunPolicyConfig, pairs []*orm.Instrument) ([]*orm.Instrument, *errs.Error) {
	if strategyState == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "policy pair filters require an explicit strategy state")
	}
	if pol == nil {
		return nil, errs.NewMsg(errs.CodeParamRequired, "policy is required")
	}
	if state == nil {
		state = strategyState.Core
	}
	if symbols == nil {
		symbols = strategyState.Symbols
	}
	if len(pol.Pairs) > 0 {
		var labels []string
		if cfg := cfgOf(strategyState); cfg != nil {
			labels = cfg.PolicyMarkets(pol)
		}
		named, err := strategyState.resolveNames(symbols, pol.Pairs, labels)
		if err != nil {
			return nil, err
		}
		pairs = named
	}
	pairs = policyMarketPairs(strategyState, symbols, pol, pairs)
	if len(pairs) == 0 || len(pol.Filters) == 0 {
		return pairs, nil
	}
	cfg := runtimeConfigFor(strategyState)
	if cfg == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "explicit strategy state requires runtime config")
	}
	strategyState.policyMu.Lock()
	filters := strategyState.policyFilters[pol.ID()]
	if filters == nil {
		created, err := goods.GetPairFiltersWithConfig(pol.Filters, false, cfg)
		if err != nil {
			strategyState.policyMu.Unlock()
			return nil, err
		}
		filters = created
		strategyState.policyFilters[pol.ID()] = filters
	}
	strategyState.policyMu.Unlock()
	curMS := runtimeTimeMSFor(strategyState)
	filterDeps := &goods.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Clock: strategyState.Clock, Symbols: symbols, Storage: strategyStorage(symbols), Markets: strategyState.Markets, Config: config.WrapSnapshot(cfg, "")},

		Exchange: exchange,
	}
	// The filters work on the symbols of one market (one venue); the same symbol of two markets is two
	// instruments, so every market is filtered on its own and mapped back to its instruments.
	type group struct {
		market *exg.MarketCtx
		items  []*orm.Instrument
	}
	var groups []*group
	index := make(map[string]*group)
	for _, ins := range pairs {
		market := strategyState.marketOf(ins)
		label := ""
		if market != nil {
			label = market.Label
		}
		g := index[label]
		if g == nil {
			g = &group{market: market}
			index[label] = g
			groups = append(groups, g)
		}
		g.items = append(g.items, ins)
	}
	if strategyState.Markets.Len() > 1 {
		order := make(map[string]int)
		for i, label := range strategyState.Markets.Labels() {
			order[label] = i
		}
		slices.SortStableFunc(groups, func(a, b *group) int {
			ia, ib := len(order), len(order)
			if a.market != nil {
				ia = order[a.market.Label]
			}
			if b.market != nil {
				ib = order[b.market.Label]
			}
			return cmp.Compare(ia, ib)
		})
	}
	res := make([]*orm.Instrument, 0, len(pairs))
	for _, g := range groups {
		scoped := *filterDeps
		if g.market != nil {
			scoped.Market = g.market
			if scoped.Exchange == nil {
				scoped.Exchange = g.market.DataExchange()
			}
		}
		names := make([]string, 0, len(g.items))
		bySymbol := make(map[string]*orm.Instrument, len(g.items))
		for _, ins := range g.items {
			names = append(names, ins.Symbol)
			bySymbol[ins.Symbol] = ins
		}
		out, err := goods.FilterPairsWithRuntimeDeps(filters, &scoped, names, curMS)
		if err != nil {
			return nil, err
		}
		for _, name := range out {
			if ins := bySymbol[name]; ins != nil {
				res = append(res, ins)
			}
		}
	}
	return res, nil
}

func cfgOf(strategyState *State) *config.Config {
	if strategyState == nil {
		return nil
	}
	return strategyState.ConfigView()
}

// policyMarketPairs keeps the instruments of the markets a policy runs on (`run_policy[].markets`, default all).
// An instrument no market lists stays: it is served by the runtime's only market.
func policyMarketPairs(state *State, symbols *orm.Catalog, pol *config.RunPolicyConfig, pairs []*orm.Instrument) []*orm.Instrument {
	if state == nil || state.ConfigView() == nil || symbols == nil || pol == nil || len(pol.Markets) == 0 || symbols.Markets().Len() == 0 {
		return pairs
	}
	res := make([]*orm.Instrument, 0, len(pairs))
	for _, ins := range pairs {
		if market := symbols.MarketFor(ins); market == nil || slices.Contains(pol.Markets, market.Label) {
			res = append(res, ins)
		}
	}
	return res
}

func ListStrats(args []string) error {
	command := NewListStratsCommand()
	command.SetArgs(args)
	return command.Execute()
}

func NewListStratsCommand() *cobra.Command {
	var prefix string
	command := &cobra.Command{
		Use:     "list-strats",
		Aliases: []string{"list_strats"},
		Short:   "list registered strategies",
		Args:    cobra.NoArgs,
		RunE: func(_ *cobra.Command, _ []string) error {
			return listStrats(prefix)
		},
	}
	command.Flags().StringVar(&prefix, "prefix", "", "strategy name prefix")
	return command
}

func listStrats(prefix string) error {
	arr := utils.KeysOfMap(snapshotStratFactories())
	if prefix != "" {
		filtered := make([]string, 0, len(arr))
		for _, code := range arr {
			if strings.HasPrefix(code, prefix) {
				filtered = append(filtered, code)
			}
		}
		arr = filtered
	}
	sort.Strings(arr)
	fmt.Println(strings.Join(arr, "\n"))
	return nil
}

// ensureSubTfSecs records the seconds of a data subscription's timeframe. A custom source has no kline period (tf may
// be empty or invalid): that is reported as an error, never a panic inside the locked registry update.
func ensureSubTfSecs(tfSecs map[string]int, source, subKey, tf string) *errs.Error {
	secs, err := utils2.TFToSecSafe(tf)
	if err != nil {
		return errs.NewMsg(core.ErrBadConfig, "invalid timeframe %q in data subscription %q (source=%s): %v", tf, subKey, source, err)
	}
	tfSecs[tf] = secs
	return nil
}

// pruneAccInfoJobs drops the cancelled jobs from accInfoJobs and records the timeframes of the remaining
// subscriptions. The unlock is deferred: a panic inside must not leave the info-jobs lock held, or Runtime.Close
// (deferred by the caller) would wait on it forever and hide the panic (the process hung with no output, issue 129).
func pruneAccInfoJobs(strategyState *State, state *core.State, symbols *orm.Catalog, exitJobs map[*StratJob]bool,
	pairTfs Warms, envKeys map[EnvKey]bool, tfSecs map[string]int, strict bool) *errs.Error {
	lockInfoJobsWrite(strategyState)
	defer unlockInfoJobsWrite(strategyState)
	for acc := range utils.MapKeys(strategyState.accInfoJobs, strict) {
		jobMap := strategyState.accInfoJobs[acc]
		newJobMap := make(map[string]map[JobKey]*StratJob)
		for subKey := range utils.MapKeys(jobMap, strict) {
			stgMap := jobMap[subKey]
			newStgMap := make(map[JobKey]*StratJob)
			for name := range orderedJobKeys(strategyState, stgMap, strict) {
				job := stgMap[name]
				if _, ok := exitJobs[job]; !ok {
					newStgMap[name] = job
					matchTf := strategyState.refineTimeFrame(job.Strat.Name, job.TimeFrame)
					pairTfs.Update(job.Ins.ID, matchTf, 0)
				}
			}
			if len(newStgMap) > 0 {
				newJobMap[subKey] = newStgMap
				source, sid, tf, ok := series.ParseDataSubKey(subKey)
				if ok {
					if _, ok = tfSecs[tf]; !ok && tf != "event" {
						if tfErr := ensureSubTfSecs(tfSecs, source, subKey, tf); tfErr != nil {
							return tfErr
						}
					}
					if source == "kline" {
						exs := symbols.BySID(sid)
						if exs != nil {
							pairTfs.Update(exs.ID, tf, 0)
							envKeys[Key(exs, tf)] = true
							initBarEnvWithState(strategyState, state, exs, tf)
						}
					}
				}
			}
		}
		strategyState.accInfoJobs[acc] = newJobMap
	}
	return nil
}
