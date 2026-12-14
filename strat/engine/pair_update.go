package engine

import (
	"slices"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banexg/errs"

	utils2 "github.com/banbox/banexg/utils"
)

type PairUpdateReq struct {
	Strat         *strat.TradeStrat
	StrategyState *State
	Core          *core.State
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
	ExitOrders    func(acc string, orders []*ormo.InOutOrder, req *strat.ExitReq) *errs.Error
	Core          *core.State
	StrategyState *State
	SymbolState   *catalog.Catalog
}

// pairRemoval keeps a disabled job routable while its outstanding orders are
// being closed. Order callbacks can be synchronous with ExitOrders, so deleting
// the job before that hook runs would orphan the strategy's lifecycle state.
type pairRemoval struct {
	account string
	envKey  strat.EnvKey
	name    string
	pair    *orm.Instrument
	job     *strat.StratJob
}

// UpdatePairs rotates the pairs of the strategy at runtime (see PairUpdateReq).
func UpdatePairs(s *strat.TradeStrat, req PairUpdateReq) (*PairUpdateResult, *errs.Error) {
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
func calcPairTfScoresForRuntime(strategyState *State, symbols *catalog.Catalog, pairs []*orm.Instrument) (map[int32]map[string]float64, *errs.Error) {
	if err := requirePairVenues(strategyState, symbols, pairs); err != nil {
		return nil, err
	}
	return strategyState.CalcPairTfScores(pairs)
}

func requirePairVenues(strategyState *State, symbols *catalog.Catalog, pairs []*orm.Instrument) *errs.Error {
	if symbols == nil && strategyState != nil {
		symbols = strategyState.Symbols
	}
	for _, pair := range pairs {
		if _, err := pairScoreVenue(strategyState, symbols, pair); err != nil {
			return err
		}
	}
	return nil
}

// resolvePairNames turns the names of a pair update into the instruments they mean in the policy's markets
// through the catalog (catalog.Catalog.ResolveNames): a full symbol, a short name expanded by the market's quote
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
	u := &pairUpdate{req: req, hooks: hooks, admissionState: req.Core, strategyState: req.StrategyState}
	if u.admissionState == nil {
		u.admissionState = hooks.Core
	}
	if u.strategyState == nil {
		u.strategyState = hooks.StrategyState
	}
	if u.strategyState == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "pair updates require the strategy state of the runtime")
	}
	if u.hooks.SymbolState == nil {
		u.hooks.SymbolState = u.strategyState.Symbols
	}
	if u.hooks.SymbolState == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "explicit strategy state requires PairUpdateHooks.SymbolState or a bound catalog")
	}
	u.strategyState.ensureMaps()
	if u.admissionState == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "pair updates require the runtime core state")
	}
	u.admissionState.EnsureRuntimeMaps()
	// Pair updates can race readers such as order managers. Build the
	// nested indexes privately and publish one replacement at the end.
	u.stgPairTfs = u.admissionState.StrategyTimeFramesSnapshot()
	u.tfSecs = u.admissionState.TimeFrameSecondsSnapshot()
	defer u.admissionState.ReplaceTimeFrameState(u.tfSecs, u.stgPairTfs)
	return u.run()
}

// pairUpdate is one applyPairUpdate call: the resolved runtime, the pairs to add and remove, and the
// bookkeeping of the removals that finish after the registry lock is released.
type pairUpdate struct {
	req            PairUpdateReq
	hooks          PairUpdateHooks
	strategyState  *State
	admissionState *core.State
	stgPairTfs     map[string]map[int32]string
	tfSecs         map[string]int

	res      *PairUpdateResult
	adds     []*orm.Instrument
	removes  []*orm.Instrument
	curMap   map[int32]string
	locked   bool
	strictBT bool

	removals         []pairRemoval
	pendingUnwatches map[string][]int32
	shutdownJobs     []*strat.StratJob
}

type pairAddition struct {
	pair            *orm.Instrument
	tf              string
	publish, cancel func()
}

func (u *pairUpdate) run() (*PairUpdateResult, *errs.Error) {
	req, ss := u.req, u.strategyState
	u.res = &PairUpdateResult{ExitOrders: map[string][]*ormo.InOutOrder{}}
	var err *errs.Error
	if u.adds, err = resolvePairNames(ss, req.Strat.Policy, req.Add...); err != nil {
		return nil, err
	}
	if u.removes, err = resolvePairNames(ss, req.Strat.Policy, req.Remove...); err != nil {
		return nil, err
	}
	lockJobsWriteForState(ss)
	u.locked = true
	defer func() {
		if u.locked {
			unlockJobsWriteForState(ss)
		}
	}()
	u.strictBT = strictBacktestFor(ss, u.admissionState)
	curMap, ok := u.stgPairTfs[req.Strat.Name]
	if !ok {
		curMap = map[int32]string{}
		u.stgPairTfs[req.Strat.Name] = curMap
	}
	u.curMap = curMap
	var allowedSet map[int32]bool
	if !req.ForceAdd {
		if allowedSet, err = u.allowedPairSet(); err != nil {
			return nil, err
		}
	}
	if u.admissionState.IsBacktest() {
		for _, exs := range u.adds {
			if err := checkBacktestTradingMarket(u.admissionState, u.hooks.SymbolState, exs); err != nil {
				return nil, err
			}
		}
	}
	if req.CloseOnRemove && u.hooks.ExitOrders == nil {
		if err := u.requireNoOpenOrdersOnRemove(); err != nil {
			return nil, err
		}
	}
	u.pendingUnwatches = make(map[string][]int32)
	u.removals = make([]pairRemoval, 0, len(u.removes))
	u.shutdownJobs = make([]*strat.StratJob, 0, len(u.removes))
	pairTfScores, err := u.scoreNewPairs()
	if err != nil {
		return nil, err
	}
	var accLimits accStratLimits
	if !req.ForceAdd {
		accLimits, _ = newAccStratLimitsForState(ss)
		for acc := range colls.MapKeys(ss.accJobs, u.strictBT) {
			for _, stgMap := range ss.accJobs[acc] {
				if _, ok := stgMap[req.Strat.Name]; ok {
					accLimits.tryAdd(acc, req.Strat.Name)
				}
			}
		}
	}
	additions, err := u.prepareAdditions(allowedSet, pairTfScores, accLimits)
	if err != nil {
		return nil, err
	}
	if err := u.publishAdditions(additions); err != nil {
		return nil, err
	}
	u.disableRemovedPairs()
	unlockJobsWriteForState(ss)
	u.locked = false
	for _, job := range u.shutdownJobs {
		if job != nil && job.Strat != nil && job.Strat.OnShutDown != nil {
			job.Strat.OnShutDown(job)
		}
	}
	if callback := ss.WsSubUnWatchFunc(); callback != nil && len(u.pendingUnwatches) > 0 {
		callback(u.pendingUnwatches)
	}
	if req.CloseOnRemove {
		if err := u.closeRemovedPairs(); err != nil {
			return nil, err
		}
	}
	allWarms := collectAllWarmsLocked(ss)
	if u.locked {
		unlockJobsWriteForState(ss)
		u.locked = false
	}
	if err := u.hooks.SubWarmPairs(allWarms, true); err != nil {
		return nil, err
	}
	return u.res, nil
}

// allowedPairSet filters the added pairs plus the admitted ones through the policy's pairlist and filters.
func (u *pairUpdate) allowedPairSet() (map[int32]bool, *errs.Error) {
	basePairs := admissionPairs(u.admissionState)
	candidates := make([]*orm.Instrument, 0, len(basePairs)+len(u.adds))
	seen := map[int32]bool{}
	for _, sid := range basePairs {
		if ins := u.hooks.SymbolState.BySID(sid); ins != nil && !seen[sid] {
			seen[sid] = true
			candidates = append(candidates, ins)
		}
	}
	for _, ins := range u.adds {
		if !seen[ins.ID] {
			seen[ins.ID] = true
			candidates = append(candidates, ins)
		}
	}
	pol := *u.req.Strat.Policy
	pol.Pairs = nil
	allowedPairs, err := getPolicyPairs(u.strategyState, u.admissionState, u.hooks.SymbolState, &pol, candidates)
	if err != nil {
		return nil, err
	}
	allowedSet := map[int32]bool{}
	for _, p := range allowedPairs {
		allowedSet[p.ID] = true
	}
	return allowedSet, nil
}

// requireNoOpenOrdersOnRemove rejects, before any side effect (open limits, unwatch, shutdown), a removal
// that would need the missing ExitOrders hook.
func (u *pairUpdate) requireNoOpenOrdersOnRemove() *errs.Error {
	for _, pair := range u.removes {
		tf, ok := u.curMap[pair.ID]
		if !ok {
			continue
		}
		envKey := strat.EnvKey{Sid: pair.ID, TF: tf}
		for _, accJobs := range u.strategyState.accJobs {
			job := accJobs[envKey][u.req.Strat.Name]
			if job == nil {
				continue
			}
			snapshot := Of(job).ExecutionSnapshot()
			if snapshot.EnteredNum > 0 || len(snapshot.LongOrders) > 0 || len(snapshot.ShortOrders) > 0 {
				return errs.NewMsg(core.ErrRunTime, "ExitOrders hook is required to close removed pair orders")
			}
		}
	}
	return nil
}

// scoreNewPairs scores the timeframes of the added pairs that have no job yet; existing ones are skipped.
func (u *pairUpdate) scoreNewPairs() (map[int32]map[string]float64, *errs.Error) {
	ss, req := u.strategyState, u.req
	pendingScores := map[int32]bool{}
	for _, pair := range u.adds {
		if _, exists := u.curMap[pair.ID]; exists {
			u.res.Skipped = append(u.res.Skipped, ss.pairName(pair))
			continue
		}
		pendingScores[pair.ID] = true
	}
	if len(pendingScores) == 0 {
		return map[int32]map[string]float64{}, nil
	}
	pairs := make([]*orm.Instrument, 0, len(pendingScores))
	for _, ins := range u.adds {
		if pendingScores[ins.ID] {
			pairs = append(pairs, ins)
		}
	}
	// A dynamically supplied strategy may be updated before it is inserted
	// into the runtime registry. Use its own policy projection for scoring
	// rather than consulting the process-wide config.
	if ss.ConfigView() == nil && req.Strat.Policy != nil && len(req.Strat.Policy.RunTimeframes) > 0 {
		cfg := &config.Config{
			RunTimeframes: req.Strat.Policy.RunTimeframes,
		}
		if err := requirePairVenues(ss, u.hooks.SymbolState, pairs); err != nil {
			return nil, err
		}
		return calcPairTfScoresWithConfig(ss, cfg, u.hooks.SymbolState, runtimeTimeMSFor(ss), pairs)
	}
	return calcPairTfScoresForRuntime(ss, u.hooks.SymbolState, pairs)
}

// prepareAdditions prepares the jobs of the pairs to add; a failure cancels everything prepared so far and
// releases the registry lock.
func (u *pairUpdate) prepareAdditions(allowedSet map[int32]bool, pairTfScores map[int32]map[string]float64,
	accLimits accStratLimits) ([]pairAddition, *errs.Error) {
	ss, req := u.strategyState, u.req
	logWarm := func(sid int32, tf string, num int) {}
	dirt := req.Strat.Policy.OdDirt()
	var additions []pairAddition
	preparedPairs := make(map[int32]bool)
	for _, exs := range u.adds {
		pair := exs.ID
		if _, exists := u.curMap[pair]; exists || preparedPairs[pair] {
			continue
		}
		if !req.ForceAdd && !allowedSet[pair] {
			u.res.Skipped = append(u.res.Skipped, ss.pairName(exs))
			u.res.Warnings = append(u.res.Warnings, "pair not allowed by pairlist/filters")
			continue
		}
		tf := req.Strat.ChooseTimeFrame(exs.Symbol, pairTfScores[pair])
		if tf == "" {
			u.res.Skipped = append(u.res.Skipped, ss.pairName(exs))
			u.res.Warnings = append(u.res.Warnings, "no valid timeframe")
			continue
		}
		envKey := strat.Key(exs, tf)
		env, exists := ss.Env(envKey)
		if !exists {
			env = newBarEnvForState(ss, u.admissionState, exs, tf)
		}
		publish, cancel, err := ss.prepareJobs(u.admissionState, u.hooks.SymbolState, req.Strat, tf, exs, env, dirt, logWarm, accLimits)
		if err != nil {
			unlockJobsWriteForState(ss)
			u.locked = false
			cancel()
			for _, addition := range slices.Backward(additions) {
				addition.cancel()
			}
			return nil, err
		}
		preparedPairs[pair] = true
		additions = append(additions, pairAddition{pair: exs, tf: tf, cancel: cancel, publish: func() {
			if !exists {
				ss.SetEnv(envKey, env)
			}
			publish()
		}})
	}
	return additions, nil
}

// publishAdditions makes the prepared jobs live and registers their pair, timeframe and websocket state.
func (u *pairUpdate) publishAdditions(additions []pairAddition) *errs.Error {
	ss, req := u.strategyState, u.req
	for _, addition := range additions {
		pair, tf := addition.pair, addition.tf
		addition.publish()
		items, ok := ss.pairStrats[pair.ID]
		if !ok {
			items = map[string]*strat.TradeStrat{}
			ss.pairStrats[pair.ID] = items
		}
		items[req.Strat.Name] = req.Strat
		u.curMap[pair.ID] = tf
		enableAdmissionPair(u.admissionState, pair.ID)
		if req.Strat.OnDataSubs != nil && req.Strat.OnData != nil {
			envKey := strat.Key(pair, tf)
			for acc := range colls.MapKeys(ss.accJobs, u.strictBT) {
				if stgMap, ok := ss.accJobs[acc][envKey]; ok {
					if job := stgMap[req.Strat.Name]; job != nil {
						if err := regWsJobLocked(ss, job); err != nil {
							return err
						}
					}
				}
			}
		}
		if _, ok := u.tfSecs[tf]; !ok {
			u.tfSecs[tf] = utils2.TFToSecs(tf)
		}
		u.res.Added = append(u.res.Added, ss.pairName(pair))
	}
	return nil
}

// disableRemovedPairs stops opening on the removed pairs; with CloseOnRemove it also queues the jobs for
// shutdown, unwatch and exit orders.
func (u *pairUpdate) disableRemovedPairs() {
	ss, req := u.strategyState, u.req
	for _, pair := range u.removes {
		tf, ok := u.curMap[pair.ID]
		if !ok {
			u.res.Skipped = append(u.res.Skipped, ss.pairName(pair))
			continue
		}
		envKey := strat.EnvKey{Sid: pair.ID, TF: tf}
		for acc := range colls.MapKeys(ss.accJobs, u.strictBT) {
			stgMap, ok := ss.accJobs[acc][envKey]
			if !ok {
				continue
			}
			job, ok := stgMap[req.Strat.Name]
			if !ok {
				continue
			}
			if req.CloseOnRemove {
				u.queueRemoval(acc, envKey, pair, job)
			} else {
				Of(job).SetOpenLimits(-1, -1)
			}
		}
		if !req.CloseOnRemove {
			u.res.Removed = append(u.res.Removed, ss.pairName(pair))
		}
	}
}

func (u *pairUpdate) queueRemoval(acc string, envKey strat.EnvKey, pair *orm.Instrument, job *strat.StratJob) {
	Of(job).SetOpenLimits(-1, -1)
	// Keep a disabled job routable until every outstanding order
	// reaches a terminal state. Live order events can arrive after
	// this method returns.
	Of(job).SetPairRemovalPending(true)
	u.shutdownJobs = append(u.shutdownJobs, job)
	for msgType, pairs := range unRegWsJobLocked(u.strategyState, job) {
		u.pendingUnwatches[msgType] = append(u.pendingUnwatches[msgType], pairs...)
	}
	u.removals = append(u.removals, pairRemoval{
		account: acc,
		envKey:  envKey,
		name:    u.req.Strat.Name,
		pair:    pair,
		job:     job,
	})
	snapshot := Of(job).ExecutionSnapshot()
	if snapshot.EnteredNum > 0 || len(snapshot.LongOrders) > 0 || len(snapshot.ShortOrders) > 0 {
		u.res.ExitOrders[acc] = append(u.res.ExitOrders[acc], snapshot.LongOrders...)
		u.res.ExitOrders[acc] = append(u.res.ExitOrders[acc], snapshot.ShortOrders...)
	}
}

// closeRemovedPairs closes the orders of the removed pairs through the ExitOrders hook, then drops the
// removed jobs that have no outstanding order left.
func (u *pairUpdate) closeRemovedPairs() *errs.Error {
	ss := u.strategyState
	if u.hooks.ExitOrders == nil && len(u.res.ExitOrders) > 0 {
		return errs.NewMsg(core.ErrRunTime, "ExitOrders hook is required to close removed pair orders")
	}
	for acc := range colls.MapKeys(u.res.ExitOrders, u.strictBT) {
		orders := u.res.ExitOrders[acc]
		if len(orders) == 0 {
			continue
		}
		if err := u.hooks.ExitOrders(acc, orders, &strat.ExitReq{Tag: core.ExitTagPairDel}); err != nil {
			return err
		}
	}
	lockJobsWriteForState(ss)
	u.locked = true
	for _, removal := range u.removals {
		ss.removeDerivedJob(removal.account, removal.job)
		accJobs := ss.accJobs[removal.account]
		if stgMap := accJobs[removal.envKey]; stgMap != nil && stgMap[removal.name] == removal.job {
			if jobHasOutstandingOrders(removal.job) {
				// The job remains in AccJobs as the callback route for the
				// pending exit. FinalizePairRotation removes it after the
				// terminal order event.
				u.res.Removed = append(u.res.Removed, ss.pairName(removal.pair))
				continue
			}
			delete(stgMap, removal.name)
			if len(stgMap) == 0 {
				delete(accJobs, removal.envKey)
			}
		}
		u.forgetRemovedPair(removal)
	}
	return nil
}

// forgetRemovedPair drops a removed pair from the pair maps and the admission set once no strategy uses it.
func (u *pairUpdate) forgetRemovedPair(removal pairRemoval) {
	ss := u.strategyState
	delete(u.curMap, removal.pair.ID)
	if items := ss.pairStrats[removal.pair.ID]; items != nil && items[removal.name] == u.req.Strat {
		delete(items, removal.name)
		if len(items) == 0 {
			delete(ss.pairStrats, removal.pair.ID)
		}
	}
	used := false
	for _, stgMap := range u.stgPairTfs {
		if _, ok := stgMap[removal.pair.ID]; ok {
			used = true
			break
		}
	}
	if !used {
		setAdmissionPair(u.admissionState, removal.pair.ID, false)
	}
	u.res.Removed = append(u.res.Removed, ss.pairName(removal.pair))
}

func collectAllWarmsLocked(strategyState *State) strat.Warms {
	all := make(strat.Warms)
	if strategyState == nil {
		return all
	}
	strategyState.ensureMaps()
	for acc := range colls.MapKeys(strategyState.accJobs, strictBacktestFor(strategyState, nil)) {
		accJobs := strategyState.accJobs[acc]
		for _, stgMap := range accJobs {
			for _, job := range stgMap {
				pair := job.Ins.ID
				tf := job.TimeFrame
				all.Update(pair, tf, job.Strat.WarmupNum)
				matchTf := strategyState.refineTimeFrame(job.Strat.Name, tf)
				all.Update(pair, matchTf, 0)
				for _, sub := range strat.CollectDataSubs(job) {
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
