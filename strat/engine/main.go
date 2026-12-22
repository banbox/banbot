package engine

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	ta "github.com/banbox/banta"
	"go.uber.org/zap"
)

// LoadJobs loads strategy registries into the runtime's strategy state, which
// supplies the core state and the symbol catalog. The state and its order state
// are required.
func (strategyState *State) LoadJobs(pairs []*orm.Instrument, tfScores map[int32]map[string]float64,
	orderState *ormo.OrderState) (strat.Warms, map[string][]*ormo.InOutOrder, *errs.Error) {
	if strategyState == nil {
		return nil, nil, errs.NewMsg(core.ErrRunTime, "loading strategy jobs requires the strategy state")
	}
	if orderState == nil {
		return nil, nil, errs.NewMsg(core.ErrRunTime, "explicit strategy state requires order state")
	}
	return strategyState.loadJobs(pairs, tfScores, orderState)
}

func (strategyState *State) loadJobs(pairs []*orm.Instrument, tfScores map[int32]map[string]float64,
	orderState *ormo.OrderState) (strat.Warms, map[string][]*ormo.InOutOrder, *errs.Error) {
	if len(pairs) == 0 || len(tfScores) == 0 {
		return nil, nil, errs.NewMsg(errs.CodeParamRequired, "`pairs` and `tfScores` are required for LoadJobs")
	}
	if strategyState == nil {
		return nil, nil, errs.NewMsg(core.ErrRunTime, "loading strategy jobs requires the strategy state")
	}
	state := strategyState.Core
	run := &loadJobsRun{ss: strategyState, state: state, symbols: strategyState.Symbols,
		pendingUnwatches: make(map[string][]int32)}
	strategyState.ensureMaps()
	// The job registry is published through immutable snapshots. Keep the
	// mutable construction phase under the same write lock used by snapshot
	// readers and pair rotation. Readers that already hold the prior snapshot
	// can continue without blocking; readers that observe the dirty bit wait
	// until this complete registry update has finished and then clone a
	// consistent view.
	lockJobsWriteForState(strategyState)
	defer func() {
		unlockJobsWriteForState(strategyState)
		for _, job := range run.pendingShutdown {
			if job != nil && job.Strat != nil && job.Strat.OnShutDown != nil {
				job.Strat.OnShutDown(job)
			}
		}
		if callback := strategyState.WsSubUnWatchFunc(); callback != nil && len(run.pendingUnwatches) > 0 {
			callback(run.pendingUnwatches)
		}
	}()
	run.strict = strictBacktestFor(strategyState, state)
	run.accounts = runtimeAccountsFor(strategyState)
	if runtimeConfigFor(strategyState) == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "explicit strategy state requires runtime config")
	}
	for account := range run.accounts {
		strategyState.jobsLocked(account)
		strategyState.infoJobsLocked(account)
	}
	if state != nil {
		state.EnsureRuntimeMaps()
	}
	// Each runtime owns these maps, so loading a second runtime cannot
	// overwrite the first runtime's admission and timeframe state.
	if state == nil {
		return nil, nil, errs.NewMsg(core.ErrRunTime, "loading strategy jobs requires the runtime core state")
	}
	// Build refresh indexes off to the side, then publish one immutable
	// replacement. Readers never observe a partially populated nested map.
	run.tfSecs = state.TimeFrameSecondsSnapshot()
	run.stgPairTfs = state.StrategyTimeFramesSnapshot()
	defer state.ReplaceTimeFrameState(run.tfSecs, run.stgPairTfs)
	state.ReplaceOrderMatchTfs(nil)
	strategyState.clearRefineCache()
	strategyState.resetJobsLocked(state, orderState)
	run.pairTfWarms = make(strat.Warms)
	// 记录每个账户下，每个策略的任务数量，防止超过账户要求数量
	run.accLimits, run.maxJobNum = newAccStratLimitsForState(strategyState)
	for _, pol := range runtimeConfigFor(strategyState).TimeSeriesPolicies() {
		if err := run.loadPolicy(pol, pairs, tfScores); err != nil {
			return nil, nil, err
		}
	}
	pr, err := run.retireJobs()
	if err != nil {
		return nil, nil, err
	}
	for p := range pr.exitPairs {
		if _, ok := pr.newPairs[p]; ok {
			delete(pr.exitPairs, p)
		}
	}
	if len(pr.exitPairs) > 0 {
		keys := make([]string, 0, len(pr.exitPairs))
		for sid := range pr.exitPairs {
			keys = append(keys, strategyState.symbolLabel(sid))
		}
		sort.Strings(keys)
		log.Info("exit pairs", zap.Int("num", len(keys)), zap.Strings("arr", keys))
	}
	setAdmissionSnapshot(state, pr.newPairs)
	strategyState.setTfScoreAdmitted(len(pr.newPairs))
	// 从AccInfoJobs中移除已取消的项
	if lockErr := pruneAccInfoJobs(strategyState, state, run.symbols, pr.exitJobs, pr.pairTfs, pr.envKeys, run.tfSecs, run.strict); lockErr != nil {
		return nil, nil, lockErr
	}
	run.pruneStaleRegistries(pr)
	run.restoreWarmCounts(pr.pairTfs)
	return pr.pairTfs, pr.accExitOds, nil
}

// loadJobsRun carries the state shared by the phases of one loadJobs call.
type loadJobsRun struct {
	ss          *State
	state       *core.State
	symbols     *ormCatalog.Catalog
	strict      bool
	accounts    map[string]*config.AccountConfig
	tfSecs      map[string]int
	stgPairTfs  map[string]map[int32]string
	pairTfWarms strat.Warms
	accLimits   accStratLimits
	maxJobNum   int

	pendingShutdown  []*strat.StratJob
	pendingUnwatches map[string][]int32
}

// policyRun is the per-policy admission state: how many jobs the policy holds and which pairs are taken.
type policyRun struct {
	pol          *config.RunPolicyConfig
	polID        string
	stgy         *strat.TradeStrat
	dirt         int
	maxNum       int
	holdNum      int
	oldAddPairs  map[int32]bool
	oldAllowOpen bool
	failTfScores map[int32]map[string]float64
	// keptTfScores are the pairs below min_tf_score that got a job because the pool is fixed and the policy has a
	// single timeframe (see admitPair).
	keptTfScores map[int32]map[string]float64
}

// loadPolicy creates the jobs of one run policy over its candidate pairs, honouring MaxPair and account limits.
func (run *loadJobsRun) loadPolicy(pol *config.RunPolicyConfig, pairs []*orm.Instrument, tfScores map[int32]map[string]float64) *errs.Error {
	ss := run.ss
	stgy, err := ss.NewStrategyChecked(pol)
	if err != nil {
		return err
	}
	polID := pol.ID()
	if stgy == nil {
		return errs.NewMsg(core.ErrRunTime, "strategy %s load fail", polID)
	}
	ss.versions[stgy.Name] = stgy.Version
	pr := &policyRun{pol: pol, polID: polID, stgy: stgy, dirt: pol.OdDirt(), maxNum: pol.MaxPair,
		oldAddPairs: make(map[int32]bool), failTfScores: make(map[int32]map[string]float64),
		keptTfScores: make(map[int32]map[string]float64),
		// 旧job允许开单的，先添加计数
		oldAllowOpen: stgy.OrderOnRotation == "open"}
	if pr.maxNum == 0 {
		pr.maxNum = run.maxJobNum
	}
	curPairs, err := getPolicyPairs(ss, run.state, run.symbols, pol, pairs)
	if err != nil {
		return err
	}
	exsList, err := callSymbols(ss, run.state, run.symbols, stgy, curPairs, tfScores)
	if err != nil {
		return err
	}
	run.countOldJobs(pr, len(exsList))
	for _, exs := range exsList {
		if pr.holdNum >= pr.maxNum || len(pr.oldAddPairs) >= pr.maxNum {
			break
		}
		if err := run.admitPair(pr, exs, tfScores); err != nil {
			return err
		}
	}
	printFailTfScores(ss, polID, stgy.MinTfScore, pr.failTfScores)
	ss.recordTfScoreMisses(polID, tfScoreMisses(ss, polID, stgy.MinTfScore, pr))
	return nil
}

// tfScoreMisses are the pairs of one policy below min_tf_score, the dropped and the kept ones.
func tfScoreMisses(ss *State, polID string, minScore float64, pr *policyRun) map[int32]TfScoreMiss {
	out := make(map[int32]TfScoreMiss, len(pr.failTfScores)+len(pr.keptTfScores))
	add := func(src map[int32]map[string]float64, action string) {
		for sid, scores := range src {
			out[sid] = TfScoreMiss{Policy: polID, Symbol: ss.symbolLabel(sid), MinTfScore: minScore, Scores: maps.Clone(scores), Action: action}
		}
	}
	add(pr.failTfScores, TfScoreDropped)
	add(pr.keptTfScores, TfScoreKept)
	return out
}

// fixedPoolTimeFrame is the timeframe a pair below min_tf_score runs on anyway: the user named the pair (a fixed
// pool, config.FixedPool) and the policy has one candidate timeframe, so the score has nothing to choose and
// removing the pair would only shrink the pool the user wrote. The score still removes pairs of a filtered pool,
// pairs of a policy with several timeframes, strategies that pick timeframes themselves (PickTimeFrame), pairs
// without stored bars, and every pair under bt_legacy_tf_score / bt_compat: v0.9.
func (run *loadJobsRun) fixedPoolTimeFrame(pr *policyRun, scores map[string]float64) (string, bool) {
	cfg := runtimeConfigFor(run.ss)
	if cfg == nil || cfg.LegacyTfScore() || !cfg.FixedPool(pr.pol) || len(scores) == 0 {
		return "", false
	}
	tf, ok := pr.stgy.SoleTimeFrame()
	if _, scored := scores[tf]; !ok || !scored {
		return "", false
	}
	return tf, true
}

// countOldJobs counts the jobs left from the previous load that may still open orders against the account limits.
func (run *loadJobsRun) countOldJobs(pr *policyRun, pairNum int) {
	ss := run.ss
	for acc := range colls.MapKeys(ss.accJobs, run.strict) {
		codes := make([]string, 0, pairNum/2)
		for _, jobs := range ss.accJobs[acc] {
			job, ok := jobs[pr.polID]
			if !ok {
				continue
			}
			snapshot := Of(job).ExecutionSnapshot()
			if snapshot.MaxOpenLong >= 0 || snapshot.MaxOpenShort >= 0 {
				pr.holdNum += 1
				pr.oldAddPairs[job.Ins.ID] = true
				if !run.accLimits.tryAdd(acc, pr.polID) {
					codes = append(codes, job.Ins.Symbol)
				}
			}
		}
		if len(codes) > 0 {
			log.Error("old job num exceed limit", zap.String("account", acc), zap.String("strategy", pr.polID),
				zap.Strings("pairs", codes))
		}
	}
}

// admitPair decides whether one pair gets a job under the policy: time frame choice, forbidden jobs,
// existing jobs, per-pair strategy parameters, then job creation.
func (run *loadJobsRun) admitPair(pr *policyRun, exs *orm.Instrument, tfScores map[int32]map[string]float64) *errs.Error {
	ss, polID := run.ss, pr.polID
	var pairAdded bool
	if pr.oldAllowOpen {
		_, pairAdded = pr.oldAddPairs[exs.ID]
	}
	pr.oldAddPairs[exs.ID] = true
	curStgy := pr.stgy
	scores := tfScores[exs.ID]
	tf := curStgy.ChooseTimeFrame(exs.Symbol, scores)
	if tf == "" {
		sole, kept := run.fixedPoolTimeFrame(pr, scores)
		if !kept {
			if !pairAdded {
				pr.failTfScores[exs.ID] = scores
			}
			return nil
		}
		tf = sole
		pr.keptTfScores[exs.ID] = scores
	}
	if jobType := jobForbidType(ss, exs.ID, tf, polID); jobType > 0 {
		if jobType > 1 && !pairAdded {
			// 任务禁止，但增加占位
			pr.holdNum += 1
			for acc := range colls.MapKeys(run.accounts, run.strict) {
				if run.accounts[acc].NoTrade {
					continue
				}
				run.accLimits.tryAdd(acc, polID)
			}
		}
		return nil
	}
	if err := checkBacktestTradingMarket(run.state, run.symbols, exs); err != nil {
		return err
	}
	items, ok := ss.pairStrats[exs.ID]
	if !ok {
		items = make(map[string]*strat.TradeStrat)
		ss.pairStrats[exs.ID] = items
	}
	if _, ok = items[polID]; ok {
		// 当前pair+stratID已有任务，跳过
		newAdd, err := markStratJob(ss, tf, polID, exs, pr.dirt, run.accLimits)
		if err != nil {
			return err
		}
		if newAdd > 0 {
			pr.holdNum += 1
		}
		return nil
	}
	// Check for proprietary parameters of the current target and reinitialize the strategy
	// 检查有当前标的专有参数，重新初始化策略
	if curPol, isDiff := pr.pol.PairDup(ss.marketLabel(exs), exs.Symbol); isDiff {
		var err *errs.Error
		curStgy, err = ss.NewStrategyChecked(curPol)
		if err != nil {
			return err
		}
		if curStgy == nil {
			return errs.NewMsg(core.ErrRunTime, "strategy %s load fail", polID)
		}
	}
	items[polID] = curStgy
	pr.holdNum += 1
	// 初始化BarEnv
	env := ss.initBarEnv(exs, tf)
	return ss.ensureJob(curStgy, tf, exs, env, pr.dirt, run.pairTfWarms.Update, run.accLimits)
}

// retireResult is what retiring the jobs that may no longer open orders leaves behind.
type retireResult struct {
	envKeys    map[strat.EnvKey]bool
	accExitOds map[string][]*ormo.InOutOrder
	exitJobs   map[*strat.StratJob]bool
	exitPairs  map[int32]bool // 不再监听的品种
	newPairs   map[int32]bool // 继续监听的品种
	pairTfs    strat.Warms
}

// retireJobs drops the jobs that may no longer open orders and hold no position, keeps the others, and
// collects the exit orders, watched pairs and time frames of the survivors.
func (run *loadJobsRun) retireJobs() (*retireResult, *errs.Error) {
	ss := run.ss
	pr := &retireResult{
		envKeys:    make(map[strat.EnvKey]bool),
		accExitOds: make(map[string][]*ormo.InOutOrder),
		exitJobs:   make(map[*strat.StratJob]bool),
		exitPairs:  make(map[int32]bool),
		newPairs:   make(map[int32]bool),
		pairTfs:    make(strat.Warms),
	}
	holdPosition := true
	if cfg := runtimeConfigFor(ss); cfg != nil && cfg.PairMgr != nil {
		holdPosition = cfg.PairMgr.PosOnRotation != "close"
	}
	for acc := range colls.MapKeys(ss.accJobs, run.strict) {
		jobs := ss.accJobs[acc]
		exitOds := make([]*ormo.InOutOrder, 0, 4)
		for envKey := range orderedEnvKeys(ss, jobs, run.strict) {
			resJobs := run.classifyEnvJobs(jobs[envKey], holdPosition, pr, &exitOds)
			if len(resJobs) == 0 {
				delete(jobs, envKey)
				continue
			}
			jobs[envKey] = resJobs
			hasLiveJob, err := run.registerLiveJobs(envKey, resJobs, pr.pairTfs)
			if err != nil {
				return nil, err
			}
			if hasLiveJob {
				pr.envKeys[envKey] = true
				pr.pairTfs.Update(envKey.Sid, envKey.TF, 0)
			}
		}
		if len(exitOds) > 0 {
			pr.accExitOds[acc] = exitOds
		}
	}
	return pr, nil
}

// classifyEnvJobs splits one environment's jobs into the survivors (returned) and the retired ones, whose
// shutdown, unwatch and exit orders are recorded.
func (run *loadJobsRun) classifyEnvJobs(envJobs map[string]*strat.StratJob, holdPosition bool, pr *retireResult,
	exitOds *[]*ormo.InOutOrder) map[string]*strat.StratJob {
	resJobs := make(map[string]*strat.StratJob)
	for name := range colls.MapKeys(envJobs, run.strict) {
		job := envJobs[name]
		snapshot := Of(job).ExecutionSnapshot()
		if snapshot.MaxOpenLong != -1 || snapshot.MaxOpenShort != -1 {
			// 可以继续开单
			resJobs[name] = job
			pr.newPairs[job.Ins.ID] = true
			continue
		}
		// disable open order
		if snapshot.EnteredNum > 0 && holdPosition {
			// 有未平仓订单，继续跟踪
			resJobs[name] = job
			continue
		}
		// 立刻平仓
		run.pendingShutdown = append(run.pendingShutdown, job)
		for msgType, pairs := range unRegWsJobLocked(run.ss, job) {
			run.pendingUnwatches[msgType] = append(run.pendingUnwatches[msgType], pairs...)
		}
		pr.exitJobs[job] = true
		pr.exitPairs[job.Ins.ID] = true
		if jobHasOutstandingOrders(job) || len(snapshot.LongOrders) > 0 || len(snapshot.ShortOrders) > 0 {
			Of(job).SetPairRemovalPending(true)
			resJobs[name] = job
			*exitOds = append(*exitOds, snapshot.LongOrders...)
			*exitOds = append(*exitOds, snapshot.ShortOrders...)
		}
	}
	return resJobs
}

// registerLiveJobs records the time frames and websocket subscriptions of the surviving jobs of one environment.
func (run *loadJobsRun) registerLiveJobs(envKey strat.EnvKey, resJobs map[string]*strat.StratJob, pairTfs strat.Warms) (bool, *errs.Error) {
	hasLiveJob := false
	pair, tf := envKey.Sid, envKey.TF
	if _, ok := run.tfSecs[tf]; !ok {
		run.tfSecs[tf] = utils2.TFToSecs(tf)
	}
	for name := range colls.MapKeys(resJobs, run.strict) {
		j := resJobs[name]
		if Of(j).PairRemovalPending() {
			continue
		}
		hasLiveJob = true
		subMap, ok := run.stgPairTfs[j.Strat.Name]
		if !ok {
			subMap = make(map[int32]string)
			run.stgPairTfs[j.Strat.Name] = subMap
		}
		subMap[pair] = tf
		if j.Strat.OnDataSubs != nil && j.Strat.OnData != nil {
			if err := regWsJobLocked(run.ss, j); err != nil {
				return false, err
			}
		}
		pairTfs.Update(pair, run.ss.refineTimeFrame(j.Strat.Name, tf), 0)
	}
	return hasLiveJob, nil
}

// pruneStaleRegistries drops pair strategies and environments that no surviving job uses.
func (run *loadJobsRun) pruneStaleRegistries(pr *retireResult) {
	ss := run.ss
	// Ensure that all pairs and TFs are recorded in the returned data to prevent them from being removed by the data subscriber
	// 确保所有pair、tf都在返回的中有记录，防止被数据订阅端移除
	for _, pairMap := range run.stgPairTfs {
		for pair, tf := range pairMap {
			pr.pairTfs.Update(pair, tf, 0)
		}
	}
	// Remove useless items from PairStrats
	// 从PairStrats中删除无用的项
	for pair, stgMap := range ss.pairStrats {
		for name := range stgMap {
			if pairMap, ok := run.stgPairTfs[name]; ok {
				if _, ok = pairMap[pair]; ok {
					continue
				}
			}
			delete(stgMap, name)
		}
	}
	// Remove useless items from Envs
	// 从Envs中删除无用的项
	for _, envKey := range ss.EnvKeys() {
		if _, ok := pr.envKeys[envKey]; !ok {
			ss.DeleteEnv(envKey)
			ss.tmpEnvLock.Lock()
			delete(ss.tmpEnvs, envKey)
			ss.tmpEnvLock.Unlock()
		}
	}
}

// restoreWarmCounts copies the warm-up counts of the previous load onto the pairs that stay.
func (run *loadJobsRun) restoreWarmCounts(pairTfs strat.Warms) {
	for pair, tfMap := range pairTfs {
		rawTfMap, ok := run.pairTfWarms[pair]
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
}

// ExitStratJobs shuts down strategy callbacks owned by one runtime.
// A nil state owns no jobs.
// ExitJobs runs the shutdown hooks of every job of this state.
func (strategyState *State) ExitJobs() {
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
		unRegWsJob(strategyState, job)
	}
}

func callSymbols(strategyState *State, state *core.State, symbols *ormCatalog.Catalog,
	stgy *strat.TradeStrat, curPairs []*orm.Instrument, tfScores map[int32]map[string]float64) ([]*orm.Instrument, *errs.Error) {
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
	adds, removes := colls.GetAddsRemoves(modified, names)
	if len(adds) > 0 || len(removes) > 0 {
		log.Info("strategy change symbols", zap.String("strategy", stgy.Name),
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
				pairTfScores, err := calcPairTfScoresForRuntime(strategyState, symbols, newPairs)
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

func printFailTfScores(state *State, stratName string, minScore float64, pairTfScores map[int32]map[string]float64) {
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
	log.Warn(fmt.Sprintf("%v: %d pairs get no job, their K-line score is below min_tf_score %.3g (set `run_policy[].min_tf_score: 0` to keep them): \n%v",
		stratName, len(pairTfScores), minScore, strings.Join(lines, "\n")))
}

// Historical K-line feeds use an unqualified symbol name as their key, so a K-line reference must be the instrument
// its symbol names on the runtime's venue: the same symbol of another scope would be merged into that feed. A
// reference of another market type must also be known to the catalog.
func checkHistoricalReferenceSubscriptions(state *core.State, symbols *ormCatalog.Catalog, subs []*strat.DataSub) *errs.Error {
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
func marketsAccept(symbols *ormCatalog.Catalog, exs *orm.Instrument) bool {
	markets := symbols.Markets()
	if markets.Len() == 0 {
		return true
	}
	for _, market := range markets.List() {
		if market.Accepts(exs.Asset, exs.Kind, exs.Inverse, exs.Quote, exs.Settle) {
			return true
		}
	}
	return false
}

// checkBacktestTradingMarket rejects a trading instrument that no market of the runtime lists: it can only be
// read as an auxiliary data subscription.
func checkBacktestTradingMarket(state *core.State, symbols *ormCatalog.Catalog, exs *orm.Instrument) *errs.Error {
	if state == nil || !state.IsBacktest() || symbols == nil || exs == nil || exs.Kind == "" ||
		marketsAccept(symbols, exs) {
		return nil
	}
	return errs.NewMsg(core.ErrBadConfig, "trading symbol %q (%s) is not an instrument of markets %s; use an auxiliary data subscription for reference prices",
		exs.Symbol, exs.Kind, strings.Join(symbols.Markets().Labels(), ", "))
}

func (strategyState *State) initBarEnv(exs *orm.Instrument, tf string) *ta.BarEnv {
	var state *core.State
	if strategyState != nil {
		state = strategyState.Core
	}
	if strategyState == nil {
		// No registry to publish into: the caller gets a private environment.
		return newBarEnvForState(nil, state, exs, tf)
	}
	strategyState.ensureMaps()
	envKey := strat.Key(exs, tf)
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

func markStratJob(strategyState *State, tf, polID string, exs *orm.Instrument, dirt int, accLimits accStratLimits) (int, *errs.Error) {
	if strategyState == nil {
		return 0, errs.NewMsg(core.ErrRunTime, "strategy state is required")
	}
	strategyState.ensureMaps()
	envKey := strat.Key(exs, tf)
	newAdd := 0
	for acc := range colls.MapKeys(strategyState.accJobs, strictBacktestFor(strategyState, nil)) {
		jobs := strategyState.accJobs[acc]
		envJobs, ok := jobs[envKey]
		if !ok {
			// 对于多账户且品种数不一样时，忽略未配置的账户
			log.Info("AccJobs not found, skip", zap.String("account", acc), zap.String("env", EnvKeyString(strategyState, envKey)))
			continue
		}
		job, ok := envJobs[polID]
		if !ok {
			log.Info("StratJob not found, skip", zap.String("account", acc), zap.String("env", EnvKeyString(strategyState, envKey)),
				zap.String("strategy", polID))
			continue
		}
		snapshot := Of(job).ExecutionSnapshot()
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
			Of(job).SetOpenLimits(maxLong, maxShort)
		}
	}
	return newAdd, nil
}

// ensureJob creates or rebinds the jobs of one strategy on one instrument and timeframe, bound to this state's
// core state and catalog.
func (strategyState *State) ensureJob(stgy *strat.TradeStrat, tf string, exs *orm.Instrument, env *ta.BarEnv, dirt int,
	logWarm func(sid int32, tf string, num int), accLimits accStratLimits) *errs.Error {
	publish, cancel, err := strategyState.prepareJobs(strategyState.Core, strategyState.Symbols, stgy, tf, exs, env, dirt, logWarm, accLimits)
	if err != nil {
		cancel()
		return err
	}
	publish()
	return nil
}

// jobPass is one prepareJobs pass: the jobs it prepared and started, published or cancelled as a unit.
type jobPass struct {
	ss                *State
	symbols           *ormCatalog.Catalog
	stgy              *strat.TradeStrat
	tf                string
	exs               *orm.Instrument
	env               *ta.BarEnv
	envKey            strat.EnvKey
	rt                strat.Runtime
	logWarm           func(sid int32, tf string, num int)
	maxLong, maxShort int
	prepared          []preparedJob
	started           []*strat.StratJob
}

type preparedJob struct {
	account   string
	job       *strat.StratJob
	allowOpen bool
	subs      []*strat.DataSub
}

func (strategyState *State) prepareJobs(state *core.State, symbols *ormCatalog.Catalog, stgy *strat.TradeStrat, tf string, exs *orm.Instrument, env *ta.BarEnv, dirt int,
	logWarm func(sid int32, tf string, num int), accLimits accStratLimits) (publish, cancel func(), err *errs.Error) {
	if strategyState == nil {
		return nil, func() {}, errs.NewMsg(core.ErrRunTime, "strategy state is required")
	}
	// the venue of the instrument's market
	exchange := strategyState.exchangeOf(exs)
	pass := &jobPass{ss: strategyState, symbols: symbols, stgy: stgy, tf: tf, exs: exs, env: env, logWarm: logWarm,
		envKey: strat.Key(exs, tf),
		// the jobs of one pass share one runtime context (prices are attached when the trader binds them)
		rt: strat.Runtime{Host: strategyState, Core: runtimeCoreFor(strategyState, state), Clock: strategyState.Clock,
			Symbols: symbols, Exchange: exchange}}
	market := strategyState.marketOf(exs)
	strategyState.ensureMaps()
	pass.maxLong, pass.maxShort = stgy.EachMaxLong, stgy.EachMaxShort
	if dirt == core.OdDirtShort {
		pass.maxLong = -1
	} else if dirt == core.OdDirtLong {
		pass.maxShort = -1
	}
	for account := range colls.MapKeys(strategyState.accJobs, strictBacktestFor(strategyState, state)) {
		if market != nil && !market.TradedBy(account) {
			// jobs are per (policy, market, instrument, timeframe, account): this account is bound to another venue
			continue
		}
		if err := pass.prepareAccountJob(account, accLimits.tryAdd(account, stgy.Name)); err != nil {
			return nil, pass.cancel, err
		}
	}
	return pass.publish, pass.cancel, nil
}

// cancel shuts down the strategies started by an aborted pass, newest first.
func (p *jobPass) cancel() {
	if p.stgy.OnShutDown != nil {
		for _, job := range slices.Backward(p.started) {
			p.stgy.OnShutDown(job)
		}
	}
}

// prepareAccountJob creates or rebinds the job of one account and collects its data subscriptions.
func (p *jobPass) prepareAccountJob(account string, allowOpen bool) *errs.Error {
	stgy := p.stgy
	job, ok := p.ss.accJobs[account][p.envKey][stgy.Name]
	if !ok {
		if !allowOpen {
			return nil
		}
		job = &strat.StratJob{
			Strat:     stgy,
			Env:       p.env,
			Ins:       p.exs,
			TimeFrame: p.tf,
			Account:   account,
		}
		Of(job).Eng().SetRuntime(p.rt)
		Of(job).Eng().InitDataHub()
		if stgy.OnStartUp != nil {
			stgy.OnStartUp(job)
			p.started = append(p.started, job)
		}
	} else {
		// an existing job keeps its prices; the rest of its context follows this pass
		rebound := p.rt
		rebound.Prices = Of(job).Eng().Runtime().Prices
		Of(job).Eng().SetRuntime(rebound)
		Of(job).Eng().RaiseDataHubCache()
	}
	var subs []*strat.DataSub
	if stgy.OnDataSubs != nil {
		limits := Of(job).ExecutionSnapshot()
		if allowOpen {
			Of(job).SetOpenLimits(p.maxLong, p.maxShort)
		}
		subs = strat.CollectDataSubs(job)
		if ok && allowOpen {
			Of(job).SetOpenLimits(limits.MaxOpenLong, limits.MaxOpenShort)
		}
	}
	if err := checkHistoricalReferenceSubscriptions(p.rt.Core, p.symbols, subs); err != nil {
		return err
	}
	for _, sub := range subs {
		if sub.Source == orm.SeriesSourceDerived && stgy.OnData == nil {
			return errs.NewMsg(core.ErrBadConfig, "%s: derived subscriptions require OnData", stgy.Name)
		}
	}
	p.prepared = append(p.prepared, preparedJob{account: account, job: job, allowOpen: allowOpen, subs: subs})
	return nil
}

// publish makes the prepared jobs visible: warm-up registration, refine time frame, job registry and info subscriptions.
func (p *jobPass) publish() {
	ss, stgy, tf, exs := p.ss, p.stgy, p.tf, p.exs
	p.logWarm(exs.ID, tf, stgy.WarmupNum)
	if stgy.Policy != nil && stgy.Policy.RefineTF == nil && !stgy.RefineTF.IsZero() {
		stgy.Policy.RefineTF = stgy.RefineTF.Selector()
	}
	if stgy.Policy != nil && stgy.Policy.RefineTF != nil {
		ss.setStrategyRefineDefault(stgy.Name, stgy.Policy.RefineTF)
	} else if !stgy.RefineTF.IsZero() {
		ss.setStrategyRefineDefault(stgy.Name, stgy.RefineTF.Selector())
	}
	matchTf := ss.refineTimeFrame(stgy.Name, tf)
	if matchTf != tf {
		p.logWarm(exs.ID, matchTf, 0)
	}
	if p.rt.Core != nil {
		p.rt.Core.EnsureRuntimeMaps()
		p.rt.Core.SetOrderMatchEnabled(matchTf, true)
		if matchTf != tf {
			p.rt.Core.MarkRefineTimeFrame(matchTf)
		}
	}
	for _, item := range p.prepared {
		jobs := ss.accJobs[item.account]
		envJobs := jobs[p.envKey]
		if envJobs == nil {
			envJobs = make(map[string]*strat.StratJob)
			jobs[p.envKey] = envJobs
		}
		envJobs[stgy.Name] = item.job
		if item.allowOpen {
			Of(item.job).SetOpenLimits(p.maxLong, p.maxShort)
		}
		// Load subscription information for other targets
		// 加载订阅其他标的信息
		if stgy.OnDataSubs != nil {
			p.registerInfoSubs(item)
		}
	}
}

// registerInfoSubs configures the data hub of a published job and indexes it under the info subscriptions it uses.
func (p *jobPass) registerInfoSubs(item preparedJob) {
	ss, stgy, job, subs := p.ss, p.stgy, item.job, item.subs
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
	hasSideInputHandler := stgy.OnData != nil ||
		stgy.OnBatchInfos != nil ||
		(!hasCustomInfoSubs && (stgy.OnBar != nil || stgy.OnBatchJobs != nil))
	if hasInfoSubs && !hasSideInputHandler {
		panic(fmt.Sprintf("%s: side-input subscriptions require `OnData` or `OnBatchInfos`", stgy.Name))
	}
	lockInfoJobsWrite(ss)
	defer unlockInfoJobsWrite(ss)
	infoJobs := ss.infoJobsLocked(item.account)
	jobKey := strat.JobKey{Strat: stgy.Name, Sid: p.exs.ID, TF: p.tf}
	if Of(job).Eng().HasDerivedSubscriptions() {
		for key, items := range infoJobs {
			if strings.HasPrefix(key, orm.SeriesSourceDerived+":") || Of(job).Eng().HiddenDataSub(key) {
				if items[jobKey] == job {
					delete(items, jobKey)
				}
			}
		}
	}
	if Of(job).Eng().ReplaceDerived(subs) {
		ss.derivedDirty.Store(true)
	}
	for _, s := range subs {
		if s == nil || s.Ins == nil || (s.Ins.ID <= 0 && s.Source != orm.SeriesSourceDerived) {
			continue
		}
		if orm.NormalizeSeriesSource(s.Source) == orm.SeriesSourceKline {
			ss.initBarEnv(s.Ins, s.TimeFrame)
			p.logWarm(s.Ins.ID, s.TimeFrame, s.WarmupNum)
		}
		subKey := s.Key().String()
		items, ok := infoJobs[subKey]
		if !ok {
			items = make(map[strat.JobKey]*strat.StratJob)
			infoJobs[subKey] = items
		}
		// 这里需要stratID+pair作为键，否则多个品种订阅同一个额外品种数据时，只记录了最后一个
		items[jobKey] = job
	}
}

/*
将jobs的MaxOpenLong,MacOpenShort都置为-1，禁止开单，并更新附加订单
*/

func (strategyState *State) resetJobs(state *core.State, orderState *ormo.OrderState) {
	if strategyState == nil {
		return
	}
	strategyState.ensureMaps()
	lockJobsWriteForState(strategyState)
	defer unlockJobsWriteForState(strategyState)
	strategyState.resetJobsLocked(state, orderState)
}

// resetJobsWithStateLocked is the construction-phase variant used by a
// registry reload that already owns jobsMu.
func (strategyState *State) resetJobsLocked(state *core.State, orderState *ormo.OrderState) {
	if strategyState == nil {
		return
	}
	strategyState.ensureMaps()
	accounts := runtimeAccountsFor(strategyState)
	strict := strictBacktestFor(strategyState, state)
	for account := range colls.MapKeys(accounts, strict) {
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
			for name := range colls.MapKeys(jobs, strict) {
				job := jobs[name]
				Of(job).Eng().InitBar(odList)
				snapshot := Of(job).ExecutionSnapshot()
				if job.Strat.OrderOnRotation != "open" || snapshot.OrderNum == 0 {
					Of(job).SetOpenLimits(-1, -1)
				} else {
					enableAdmissionPair(state, job.Ins.ID)
				}
			}
		}
	}
}

func jobHasOutstandingOrders(job *strat.StratJob) bool {
	if job == nil {
		return false
	}
	snapshot := Of(job).ExecutionSnapshot()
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
				if job == nil || !Of(job).PairRemovalPending() || jobHasOutstandingOrders(job) {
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
				if job != nil && Of(job).PairRemovalPending() {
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
func RegisterWsJob(strategyState *State, job *strat.StratJob) *errs.Error {
	return regWsJob(strategyState, job)
}

func regWsJob(strategyState *State, j *strat.StratJob) *errs.Error {
	if strategyState == nil {
		return errs.NewMsg(core.ErrRunTime, "strategy state is required to register websocket jobs")
	}
	strategyState.ensureMaps()
	lockJobsWriteForState(strategyState)
	defer unlockJobsWriteForState(strategyState)
	return regWsJobLocked(strategyState, j)
}

func regWsJobLocked(strategyState *State, j *strat.StratJob) *errs.Error {
	if strategyState == nil {
		return errs.NewMsg(core.ErrRunTime, "strategy state is required to register websocket jobs")
	}
	strategyState.ensureMaps()
	if j.Strat.OnData == nil {
		return nil
	}
	for _, sub := range strat.CollectWsSubs(j) {
		msgType, _ := strat.WsSubKind(sub)
		if _, ok := core.WsSubMap[msgType]; !ok {
			return errs.NewMsg(errs.CodeRunTime, "Ws(%s) for %s is invalid", msgType, j.Strat.Name)
		}
		if sub.Ins == nil || sub.Ins.ID == 0 {
			return errs.NewMsg(errs.CodeRunTime, "Ws(%s) of %s names an unknown instrument", msgType, j.Strat.Name)
		}
		pairMap, ok := strategyState.wsSubJobs[msgType]
		if !ok {
			pairMap = make(map[int32]map[*strat.StratJob]bool)
			strategyState.wsSubJobs[msgType] = pairMap
		}
		jobMap, ok := pairMap[sub.Ins.ID]
		if !ok {
			jobMap = make(map[*strat.StratJob]bool)
			pairMap[sub.Ins.ID] = jobMap
		}
		jobMap[j] = true
	}
	return nil
}

func unRegWsJob(strategyState *State, j *strat.StratJob) {
	if strategyState == nil {
		return
	}
	strategyState.ensureMaps()
	lockJobsWriteForState(strategyState)
	unwatches := unRegWsJobLocked(strategyState, j)
	callback := strategyState.WsSubUnWatchFunc()
	unlockJobsWriteForState(strategyState)
	if callback != nil && len(unwatches) > 0 {
		callback(unwatches)
	}
}

func unRegWsJobLocked(strategyState *State, j *strat.StratJob) map[string][]int32 {
	if strategyState == nil {
		return nil
	}
	strategyState.ensureMaps()
	unwatches := make(map[string][]int32)
	for msgType, pairMap := range strategyState.wsSubJobs {
		for sid, jobMap := range pairMap {
			if !jobMap[j] {
				continue
			}
			delete(jobMap, j)
			if len(jobMap) == 0 {
				unwatches[msgType] = append(unwatches[msgType], sid)
			}
		}
	}
	for _, sids := range unwatches {
		slices.Sort(sids)
	}
	return unwatches
}

func strategyStorage(symbols *ormCatalog.Catalog) *storage.Storage {
	if symbols == nil {
		return nil
	}
	return symbols.Storage()
}

// getPolicyPairs applies policy filters using the strategy
// state's immutable configuration and clock. pairs are the instruments of the runtime; `run_policy[].pairs`
// replaces them with the instruments those names mean in the policy's markets.
func getPolicyPairs(strategyState *State, state *core.State, symbols *ormCatalog.Catalog,
	pol *config.RunPolicyConfig, pairs []*orm.Instrument) ([]*orm.Instrument, *errs.Error) {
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
	filterDeps := &goods.FilterContext{
		Env: &rtenv.Env{Core: state, Clock: strategyState.Clock, Symbols: symbols, Storage: strategyStorage(symbols), Markets: strategyState.Markets, Config: config.WrapSpec(cfg, "")},
	}
	// The filters work on the symbols of one market (one venue); the same symbol of two markets is two
	// instruments, so every market is filtered on its own and mapped back to its instruments.
	type group struct {
		market *exgmarket.MarketCtx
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
		out, err := goods.FilterPairs(filters, &scoped, names, curMS)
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
func policyMarketPairs(state *State, symbols *ormCatalog.Catalog, pol *config.RunPolicyConfig, pairs []*orm.Instrument) []*orm.Instrument {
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
func pruneAccInfoJobs(strategyState *State, state *core.State, symbols *ormCatalog.Catalog, exitJobs map[*strat.StratJob]bool,
	pairTfs strat.Warms, envKeys map[strat.EnvKey]bool, tfSecs map[string]int, strict bool) *errs.Error {
	lockInfoJobsWrite(strategyState)
	defer unlockInfoJobsWrite(strategyState)
	for acc := range colls.MapKeys(strategyState.accInfoJobs, strict) {
		jobMap := strategyState.accInfoJobs[acc]
		newJobMap := make(map[string]map[strat.JobKey]*strat.StratJob)
		for subKey := range colls.MapKeys(jobMap, strict) {
			stgMap := jobMap[subKey]
			newStgMap := make(map[strat.JobKey]*strat.StratJob)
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
							envKeys[strat.Key(exs, tf)] = true
							strategyState.initBarEnv(exs, tf)
						}
					}
				}
			}
		}
		strategyState.accInfoJobs[acc] = newJobMap
	}
	return nil
}
