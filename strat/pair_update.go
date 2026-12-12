package strat

import (
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

type PairUpdateReq struct {
	Strat         *TradeStrat
	StrategyState *State
	Core          *core.State
	Exchange      banexg.BanExchange
	// Add and Remove name pairs: a symbol (read in every market of the policy), or `label@symbol` to name one
	// market. A symbol listed by two markets of the policy adds or removes both instruments.
	Add           []string
	Remove        []string
	CloseOnRemove bool
	ForceAdd      bool
	Reason        string
}

// PairUpdateResult lists the pair names (symbol, or `label@symbol` when several markets list the symbol) of an update.
type PairUpdateResult struct {
	Added      []string
	Removed    []string
	Skipped    []string
	ExitOrders map[string][]*ormo.InOutOrder
	Warnings   []string
}

type PairUpdateHooks struct {
	SubWarmPairs  func(items map[int32]map[string]int, delOther bool) *errs.Error
	ExitOrders    func(acc string, orders []*ormo.InOutOrder, req *ExitReq) *errs.Error
	Core          *core.State
	StrategyState *State
	SymbolState   *orm.Catalog
	Exchange      banexg.BanExchange
}

// pairRemoval keeps a disabled job routable while its outstanding orders are
// being closed. Order callbacks can be synchronous with ExitOrders, so deleting
// the job before that hook runs would orphan the strategy's lifecycle state.
type pairRemoval struct {
	account string
	envKey  EnvKey
	name    string
	pair    *orm.Instrument
	job     *StratJob
}

func (s *TradeStrat) UpdatePairs(req PairUpdateReq) (*PairUpdateResult, *errs.Error) {
	if req.Strat == nil {
		req.Strat = s
	}
	if req.Strat != s {
		return nil, errs.NewMsg(errs.CodeParamRequired, "req.Strat mismatch")
	}
	return applyPairUpdate(req)
}

// calcPairTfScoresForRuntime scores instruments added to a running runtime. Every instrument must have a venue,
// whatever the timeframes are: one no market serves cannot be rotated in.
func calcPairTfScoresForRuntime(strategyState *State, symbols *orm.Catalog, exchange banexg.BanExchange, pairs []*orm.Instrument) (map[int32]map[string]float64, *errs.Error) {
	if err := requirePairVenues(strategyState, symbols, exchange, pairs); err != nil {
		return nil, err
	}
	return CalcPairTfScoresWithState(strategyState, symbols, exchange, pairs)
}

func requirePairVenues(strategyState *State, symbols *orm.Catalog, exchange banexg.BanExchange, pairs []*orm.Instrument) *errs.Error {
	if symbols == nil && strategyState != nil {
		symbols = strategyState.Symbols
	}
	for _, pair := range pairs {
		if _, err := pairScoreVenue(strategyState, symbols, exchange, pair); err != nil {
			return err
		}
	}
	return nil
}

// resolvePairNames turns the names of a pair update into the instruments they mean in the policy's markets
// through the catalog (orm.Catalog.ResolveNames): a full symbol, a short name expanded by the market's quote
// preference, or `label@name`. A name listed by two markets is two instruments.
func resolvePairNames(state *State, pol *config.RunPolicyConfig, names ...string) ([]*orm.Instrument, *errs.Error) {
	if state == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "strategy state is required to resolve pairs")
	}
	if len(names) == 0 {
		return nil, nil
	}
	var labels []string
	if state.ConfigView() != nil && pol != nil {
		labels = pol.Markets
	}
	return state.resolveNames(state.Symbols, names, labels)
}

// applyPairUpdate rotates pairs inside the strategy state named by the
// request. There is no process-wide registry: a request without
// StrategyState has no hooks and is rejected like any runtime without them.
func applyPairUpdate(req PairUpdateReq) (*PairUpdateResult, *errs.Error) {
	var hooks PairUpdateHooks
	if req.StrategyState != nil {
		hooks = req.StrategyState.PairUpdateHooks()
	}
	if hooks.SubWarmPairs == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "pair updates are not available in this runtime: hooks are installed only for backtests; on the execution-backed prod/dry_run path pairs are fixed at startup and must be declared in the configuration")
	}
	if req.Strat == nil || req.Strat.Policy == nil {
		return nil, errs.NewMsg(errs.CodeParamRequired, "Strat and Strat.Policy are required")
	}
	admissionState := req.Core
	if admissionState == nil {
		admissionState = hooks.Core
	}
	strategyState := req.StrategyState
	if strategyState == nil {
		strategyState = hooks.StrategyState
	}
	if strategyState == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "pair updates require the strategy state of the runtime")
	}
	if hooks.SymbolState == nil {
		hooks.SymbolState = strategyState.Symbols
	}
	if hooks.SymbolState == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "explicit strategy state requires PairUpdateHooks.SymbolState or a bound catalog")
	}
	strategyState.ensureMaps()
	exchange := req.Exchange
	if exchange == nil {
		exchange = hooks.Exchange
	}
	var stgPairTfs map[string]map[int32]string
	var tfSecs map[string]int
	if admissionState != nil {
		admissionState.EnsureRuntimeMaps()
		// Pair updates can race readers such as order managers. Build the
		// nested indexes privately and publish one replacement at the end.
		stgPairTfs = admissionState.StrategyTimeFramesSnapshot()
		tfSecs = admissionState.TimeFrameSecondsSnapshot()
		defer admissionState.ReplaceTimeFrameState(tfSecs, stgPairTfs)
	} else {
		return nil, errs.NewMsg(core.ErrRunTime, "pair updates require the runtime core state")
	}
	res := &PairUpdateResult{ExitOrders: map[string][]*ormo.InOutOrder{}}
	adds, err := resolvePairNames(strategyState, req.Strat.Policy, req.Add...)
	if err != nil {
		return nil, err
	}
	removes, err := resolvePairNames(strategyState, req.Strat.Policy, req.Remove...)
	if err != nil {
		return nil, err
	}
	lockJobsWriteForState(strategyState)
	locked := true
	defer func() {
		if locked {
			unlockJobsWriteForState(strategyState)
		}
	}()
	curMap, ok := stgPairTfs[req.Strat.Name]
	if !ok {
		curMap = map[int32]string{}
		stgPairTfs[req.Strat.Name] = curMap
	}
	allowedSet := map[int32]bool{}
	if !req.ForceAdd {
		basePairs := admissionPairs(admissionState)
		candidates := make([]*orm.Instrument, 0, len(basePairs)+len(adds))
		seen := map[int32]bool{}
		for _, sid := range basePairs {
			if ins := hooks.SymbolState.BySID(sid); ins != nil && !seen[sid] {
				seen[sid] = true
				candidates = append(candidates, ins)
			}
		}
		for _, ins := range adds {
			if !seen[ins.ID] {
				seen[ins.ID] = true
				candidates = append(candidates, ins)
			}
		}
		pol := *req.Strat.Policy
		pol.Pairs = nil
		allowedPairs, err := getPolicyPairsWithStrategyState(strategyState, admissionState, hooks.SymbolState, exchange, &pol, candidates)
		if err != nil {
			return nil, err
		}
		for _, p := range allowedPairs {
			allowedSet[p.ID] = true
		}
	}
	if admissionState != nil && admissionState.BackTestMode {
		for _, exs := range adds {
			if err := checkBacktestTradingMarket(admissionState, hooks.SymbolState, exs); err != nil {
				return nil, err
			}
		}
	}
	if req.CloseOnRemove && hooks.ExitOrders == nil {
		// Validate before any side effect (open limits, unwatch, shutdown).
		for _, pair := range removes {
			tf, ok := curMap[pair.ID]
			if !ok {
				continue
			}
			envKey := EnvKey{Sid: pair.ID, TF: tf}
			for _, accJobs := range strategyState.accJobs {
				job := accJobs[envKey][req.Strat.Name]
				if job == nil {
					continue
				}
				snapshot := job.ExecutionSnapshot()
				if snapshot.EnteredNum > 0 || len(snapshot.LongOrders) > 0 || len(snapshot.ShortOrders) > 0 {
					return nil, errs.NewMsg(core.ErrRunTime, "ExitOrders hook is required to close removed pair orders")
				}
			}
		}
	}
	removals := make([]pairRemoval, 0, len(removes))
	pendingUnwatches := make(map[string][]int32)
	shutdownJobs := make([]*StratJob, 0, len(removes))
	pendingScores := map[int32]bool{}
	for _, pair := range adds {
		if _, exists := curMap[pair.ID]; exists {
			res.Skipped = append(res.Skipped, strategyState.pairName(pair))
			continue
		}
		pendingScores[pair.ID] = true
	}
	pairTfScores := map[int32]map[string]float64{}
	if len(pendingScores) > 0 {
		pairs := make([]*orm.Instrument, 0, len(pendingScores))
		for _, ins := range adds {
			if pendingScores[ins.ID] {
				pairs = append(pairs, ins)
				delete(pendingScores, ins.ID)
				pendingScores[ins.ID] = true
			}
		}
		var scores map[int32]map[string]float64
		var err *errs.Error
		// A dynamically supplied strategy may be updated before it is inserted
		// into the runtime registry. Use its own policy projection for scoring
		// rather than consulting the process-wide config.
		if strategyState.ConfigView() == nil && req.Strat.Policy != nil && len(req.Strat.Policy.RunTimeframes) > 0 {
			cfg := &config.Config{
				RunTimeframes: req.Strat.Policy.RunTimeframes,
			}
			if err = requirePairVenues(strategyState, hooks.SymbolState, exchange, pairs); err != nil {
				return nil, err
			}
			scores, err = calcPairTfScoresWithConfig(strategyState, cfg, hooks.SymbolState, exchange, runtimeTimeMSFor(strategyState), pairs)
		} else {
			scores, err = calcPairTfScoresForRuntime(strategyState, hooks.SymbolState, exchange, pairs)
		}
		if err != nil {
			return nil, err
		}
		pairTfScores = scores
	}
	var accLimits accStratLimits
	if !req.ForceAdd {
		accLimits, _ = newAccStratLimitsForState(strategyState)
		for acc := range utils.MapKeys(strategyState.accJobs, strictBacktestFor(strategyState, admissionState)) {
			jobsMap := strategyState.accJobs[acc]
			for _, stgMap := range jobsMap {
				if _, ok := stgMap[req.Strat.Name]; ok {
					accLimits.tryAdd(acc, req.Strat.Name)
				}
			}
		}
	}
	logWarm := func(sid int32, tf string, num int) {}
	dirt := req.Strat.Policy.OdDirt()
	type pairAddition struct {
		pair            *orm.Instrument
		tf              string
		publish, cancel func()
	}
	var additions []pairAddition
	preparedPairs := make(map[int32]bool)
	for _, exs := range adds {
		pair := exs.ID
		if _, exists := curMap[pair]; exists || preparedPairs[pair] {
			continue
		}
		if !req.ForceAdd && !allowedSet[pair] {
			res.Skipped = append(res.Skipped, strategyState.pairName(exs))
			res.Warnings = append(res.Warnings, "pair not allowed by pairlist/filters")
			continue
		}
		scores := pairTfScores[pair]
		tf := req.Strat.pickTimeFrame(exs.Symbol, scores)
		if tf == "" {
			res.Skipped = append(res.Skipped, strategyState.pairName(exs))
			res.Warnings = append(res.Warnings, "no valid timeframe")
			continue
		}
		envKey := Key(exs, tf)
		env, exists := strategyState.Env(envKey)
		if !exists {
			env = newBarEnvForState(strategyState, admissionState, exs, tf)
		}
		publish, cancel, err := prepareStratJobsWithExchange(strategyState, admissionState, exchange, req.Strat, tf, exs, env, dirt, logWarm, accLimits, hooks.SymbolState)
		if err != nil {
			unlockJobsWriteForState(strategyState)
			locked = false
			cancel()
			for _, addition := range slices.Backward(additions) {
				addition.cancel()
			}
			return nil, err
		}
		preparedPairs[pair] = true
		additions = append(additions, pairAddition{pair: exs, tf: tf, cancel: cancel, publish: func() {
			if !exists {
				strategyState.SetEnv(envKey, env)
			}
			publish()
		}})
	}
	for _, addition := range additions {
		pair, tf := addition.pair, addition.tf
		addition.publish()
		items, ok := strategyState.pairStrats[pair.ID]
		if !ok {
			items = map[string]*TradeStrat{}
			strategyState.pairStrats[pair.ID] = items
		}
		items[req.Strat.Name] = req.Strat
		curMap[pair.ID] = tf
		enableAdmissionPair(admissionState, pair.ID)
		if len(req.Strat.WsSubs) > 0 {
			envKey := Key(pair, tf)
			for acc := range utils.MapKeys(strategyState.accJobs, strictBacktestFor(strategyState, admissionState)) {
				jobsMap := strategyState.accJobs[acc]
				if stgMap, ok := jobsMap[envKey]; ok {
					if job := stgMap[req.Strat.Name]; job != nil {
						if err := regWsJobLockedWithState(strategyState, job); err != nil {
							return nil, err
						}
					}
				}
			}
		}
		if _, ok := tfSecs[tf]; !ok {
			tfSecs[tf] = utils2.TFToSecs(tf)
		}
		res.Added = append(res.Added, strategyState.pairName(pair))
	}
	for _, pair := range removes {
		tf, ok := curMap[pair.ID]
		if !ok {
			res.Skipped = append(res.Skipped, strategyState.pairName(pair))
			continue
		}
		envKey := EnvKey{Sid: pair.ID, TF: tf}
		for acc := range utils.MapKeys(strategyState.accJobs, strictBacktestFor(strategyState, admissionState)) {
			accJobs := strategyState.accJobs[acc]
			if stgMap, ok := accJobs[envKey]; ok {
				if job, ok := stgMap[req.Strat.Name]; ok {
					if req.CloseOnRemove {
						job.SetOpenLimits(-1, -1)
						// Keep a disabled job routable until every outstanding order
						// reaches a terminal state. Live order events can arrive after
						// this method returns.
						job.SetPairRemovalPending(true)
						shutdownJobs = append(shutdownJobs, job)
						for msgType, pairs := range unRegWsJobLockedWithState(strategyState, job) {
							pendingUnwatches[msgType] = append(pendingUnwatches[msgType], pairs...)
						}
						removals = append(removals, pairRemoval{
							account: acc,
							envKey:  envKey,
							name:    req.Strat.Name,
							pair:    pair,
							job:     job,
						})
						snapshot := job.ExecutionSnapshot()
						if snapshot.EnteredNum > 0 || len(snapshot.LongOrders) > 0 || len(snapshot.ShortOrders) > 0 {
							res.ExitOrders[acc] = append(res.ExitOrders[acc], snapshot.LongOrders...)
							res.ExitOrders[acc] = append(res.ExitOrders[acc], snapshot.ShortOrders...)
						}
					} else {
						job.SetOpenLimits(-1, -1)
					}
				}
			}
		}
		if !req.CloseOnRemove {
			res.Removed = append(res.Removed, strategyState.pairName(pair))
		}
	}
	unlockJobsWriteForState(strategyState)
	locked = false
	for _, job := range shutdownJobs {
		if job != nil && job.Strat != nil && job.Strat.OnShutDown != nil {
			job.Strat.OnShutDown(job)
		}
	}
	if callback := strategyState.WsSubUnWatchFunc(); callback != nil && len(pendingUnwatches) > 0 {
		callback(pendingUnwatches)
	}
	if req.CloseOnRemove {
		if hooks.ExitOrders == nil && len(res.ExitOrders) > 0 {
			return nil, errs.NewMsg(core.ErrRunTime, "ExitOrders hook is required to close removed pair orders")
		}
		for acc := range utils.MapKeys(res.ExitOrders, strictBacktestFor(strategyState, admissionState)) {
			orders := res.ExitOrders[acc]
			if len(orders) == 0 {
				continue
			}
			if err := hooks.ExitOrders(acc, orders, &ExitReq{Tag: core.ExitTagPairDel}); err != nil {
				return nil, err
			}
		}
		lockJobsWriteForState(strategyState)
		locked = true
		for _, removal := range removals {
			strategyState.removeDerivedJob(removal.account, removal.job)
			accJobs := strategyState.accJobs[removal.account]
			if stgMap := accJobs[removal.envKey]; stgMap != nil && stgMap[removal.name] == removal.job {
				if jobHasOutstandingOrders(removal.job) {
					// The job remains in AccJobs as the callback route for the
					// pending exit. FinalizePairRotation removes it after the
					// terminal order event.
					res.Removed = append(res.Removed, strategyState.pairName(removal.pair))
					continue
				}
				delete(stgMap, removal.name)
				if len(stgMap) == 0 {
					delete(accJobs, removal.envKey)
				}
			}
			delete(curMap, removal.pair.ID)
			if items := strategyState.pairStrats[removal.pair.ID]; items != nil && items[removal.name] == req.Strat {
				delete(items, removal.name)
				if len(items) == 0 {
					delete(strategyState.pairStrats, removal.pair.ID)
				}
			}
			used := false
			for _, stgMap := range stgPairTfs {
				if _, ok := stgMap[removal.pair.ID]; ok {
					used = true
					break
				}
			}
			if !used {
				setAdmissionPair(admissionState, removal.pair.ID, false)
			}
			res.Removed = append(res.Removed, strategyState.pairName(removal.pair))
		}
	}
	allWarms := collectAllWarmsLockedWithState(strategyState)
	if locked {
		unlockJobsWriteForState(strategyState)
		locked = false
	}
	if err := hooks.SubWarmPairs(allWarms, true); err != nil {
		return nil, err
	}
	return res, nil
}

func collectAllWarmsLockedWithState(strategyState *State) Warms {
	all := make(Warms)
	if strategyState == nil {
		return all
	}
	strategyState.ensureMaps()
	for acc := range utils.MapKeys(strategyState.accJobs, strictBacktestFor(strategyState, nil)) {
		accJobs := strategyState.accJobs[acc]
		for _, stgMap := range accJobs {
			for _, job := range stgMap {
				pair := job.Ins.ID
				tf := job.TimeFrame
				all.Update(pair, tf, job.Strat.WarmupNum)
				matchTf := strategyState.refineTimeFrame(job.Strat.Name, tf)
				all.Update(pair, matchTf, 0)
				for _, sub := range CollectDataSubs(job) {
					if sub == nil || orm.NormalizeSeriesSource(sub.Source) != orm.SeriesSourceKline || sub.Ins == nil {
						continue
					}
					all.Update(sub.Ins.ID, sub.TimeFrame, sub.WarmupNum)
				}
			}
		}
		break
	}
	return all
}
