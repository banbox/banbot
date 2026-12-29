package engine

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	ta "github.com/banbox/banta"
	"go.uber.org/zap"
)

// State owns mutable strategy data for one runtime. The registry maps are
// intentionally concrete fields so hot-path callers do not pay for a lookup
// layer or an allocation. Callers own lifecycle synchronization for those
// registries; callback and cache helpers protect their own mutations.
// runtimeEnv aliases the shared Env under the name State embeds it by.
type runtimeEnv = rtenv.Env

type State struct {
	runtimeBindMu sync.Mutex
	// bindTxMu serializes whole composition-root binding transactions (strategy + order state) on this state.
	bindTxMu sync.Mutex
	// The runtime's shared handles (Core, Clock, Config, Symbols, Markets, ...), bound once by BindEnv and promoted
	// onto the state (the embedded name is runtimeEnv because State.Env is the bar-environment lookup). Never nil:
	// an unbound state holds an empty Env, so hot paths read plain concrete pointers and never use process-wide
	// configuration.
	*runtimeEnv
	// runtimeAccounts is the mutable execution account state owned by a Runtime.
	// It is separate from Config because StakePctAmt changes while a run is live.
	runtimeAccounts *rtenv.AccountBook
	runtimeOrders   *ormo.OrderState
	// review holds what lets reviews change orders, nil unless ai_advice.review.apply is bound, see BindReview.
	review reviewPointer
	// refusals keeps refused entries for the dashboard; nil until EnableRefusalLog.
	refusals atomic.Pointer[refusalLog]
	// adjEventSubs observe adjustment events (ex-dates, contract rolls), see ApplyAdjEvent.
	adjEventMu            sync.RWMutex
	adjEventSubs          []FnAdjEvent
	mappedMu              sync.RWMutex
	mapped                map[int32]mappedContract  // continuous sid -> contract in effect
	rollChecked           map[int32]bool            // continuous sids whose interrupted rolls were reconciled
	rollLines             map[int32]*orm.FactorLine // continuous sid -> roll table the feeder runs on (roll_line.go)
	contractQuotes        map[string]ContractQuote  // contract symbol -> last raw bar facts (roll_market.go)
	rejectObsMu           sync.RWMutex
	rejectObs             []FnRejectObserver
	orderProcessor        strat.FuncProcessOrders
	orderRequestObserver  OrderRequestObserver
	orderProcessorOwner   any
	orderProcessorAccount string
	accountMetrics        strat.FuncAccountMetrics
	accountMetricsOwner   any
	accountMetricsAccount string
	accountMetricsMu      sync.Mutex
	accountPeakEquities   map[string]float64
	factories             map[string]strat.FuncMakeStrat

	versions map[string]int
	// Every per-instrument registry is keyed by sid (EnvKey = sid + timeframe): one symbol listed by two markets
	// is two instruments with separate environments, jobs and subscriptions.
	envs        map[strat.EnvKey]*ta.BarEnv
	tmpEnvs     map[strat.EnvKey]*ta.BarEnv
	accJobs     map[string]map[strat.EnvKey]map[string]*strat.StratJob
	accInfoJobs map[string]map[string]map[strat.JobKey]*strat.StratJob
	pairStrats  map[int32]map[string]*strat.TradeStrat
	forbidJobs  map[strat.EnvKey]map[string]bool
	wsSubJobs   map[string]map[int32]map[*strat.StratJob]bool

	AccOdSubs      map[string][]strat.FnOdChange
	stopFailSubs   map[string][]func(string, core.StopEditFailure)
	AccFailOpens   map[string]map[string]int
	WsSubUnWatch   func(map[string][]int32)
	cacheStrats    map[string]*strat.TradeStrat
	pairHooks      PairUpdateHooks
	pairHooksMu    sync.RWMutex
	orderSubLock   sync.Mutex
	failOpenLock   sync.Mutex
	paramWarnMu    sync.Mutex
	paramWarns     map[string]*ParamWarning
	cacheMu        sync.Mutex
	strategyMakeMu sync.Mutex
	tmpEnvLock     sync.Mutex
	envMu          sync.RWMutex
	wsUnwatchMu    sync.RWMutex
	jobsMu         sync.RWMutex
	infoJobsMu     sync.RWMutex
	policyMu       sync.Mutex
	policyFilters  map[string][]goods.Filter
	// tfScoreMiss are the pairs below min_tf_score of the last load, by policy and sid (TfScoreReport).
	tfScoreMu       sync.Mutex
	tfScoreMiss     map[string]map[int32]TfScoreMiss
	tfScoreAdmitted int
	tfScoreLoads    int
	refineMu        sync.RWMutex
	refineTF        map[string]map[string]string
	strategyRefine  map[string]any
	// Registry snapshots are rebuilt only after a registry write. Readers on
	// the bar path borrow these immutable maps instead of cloning them for
	// every event. The underlying StratJob pointers remain state-owned; only
	// registry membership is snapshotted here.
	jobsSnapshot      atomic.Pointer[jobRegistrySnapshot]
	jobsSnapshotDirty atomic.Bool
	infoSnapshot      atomic.Pointer[infoJobRegistrySnapshot]
	infoSnapshotDirty atomic.Bool
	// infoJobsVer increases on every write of the side-input job registry (accInfoJobs); readers that cache
	// a value derived from it, such as the per-feeder kline field plan, revalidate by comparing versions.
	infoJobsVer atomic.Uint64

	klineFieldMu    sync.Mutex
	klineFieldCache map[klineFieldKey]*klineFieldEntry

	derivedRegistry atomic.Pointer[strat.DerivedRegistry]
	derivedDirty    atomic.Bool
	inlineDerived   strat.InlineDerivedCache

	// fin holds the fundamentals timelines the jobs read point-in-time (see FinView).
	fin strat.FinStore
	// bondLoad replaces the stored-terms reader of StratJob.Bond (SetBondLoader).
	bondLoad atomic.Pointer[func(ins *orm.Instrument) (strat.BondFacts, bool, error)]

	// rejects counts refused entries and exits by reason (RejectCounts); eventIdx finds the job of an order.
	rejects    rejectBook
	funnel     [strat.FunnelKinds]atomic.Int64 // entry funnel counters (EntryFunnel), diagnostics only
	eventIdxMu sync.Mutex
	eventIdx   *jobIndex
	// ext holds per-State wiring owned by packages strat does not import (see Ext).
	ext sync.Map
	// bridge is the account view the runtime binds (see AccountBridge).
	bridge atomic.Pointer[bridgeBox]
}

// NewState creates an isolated strategy state with every registry ready for
// use.
func NewState() *State {
	return &State{
		runtimeEnv:          &rtenv.Env{},
		factories:           strat.SnapshotStrategyFactories(),
		versions:            make(map[string]int),
		envs:                make(map[strat.EnvKey]*ta.BarEnv),
		tmpEnvs:             make(map[strat.EnvKey]*ta.BarEnv),
		accJobs:             make(map[string]map[strat.EnvKey]map[string]*strat.StratJob),
		accInfoJobs:         make(map[string]map[string]map[strat.JobKey]*strat.StratJob),
		pairStrats:          make(map[int32]map[string]*strat.TradeStrat),
		forbidJobs:          make(map[strat.EnvKey]map[string]bool),
		wsSubJobs:           make(map[string]map[int32]map[*strat.StratJob]bool),
		AccOdSubs:           make(map[string][]strat.FnOdChange),
		AccFailOpens:        make(map[string]map[string]int),
		cacheStrats:         make(map[string]*strat.TradeStrat),
		policyFilters:       make(map[string][]goods.Filter),
		refineTF:            make(map[string]map[string]string),
		strategyRefine:      make(map[string]any),
		accountPeakEquities: make(map[string]float64),
	}
}

// BindEnv attaches the runtime's shared handles consumed by strategy loading, pair filters, and event callbacks.
// The binding is explicit and should be performed before loading any jobs.
func (s *State) BindEnv(env *rtenv.Env) {
	if s == nil {
		return
	}
	if env == nil {
		env = &rtenv.Env{}
	}
	s.runtimeEnv = env
	if env.Symbols != nil && env.ConfigView() != nil {
		env.Symbols.SetRollRules(func(ins *orm.Instrument) orm.RollRule {
			rc := s.RollConfigOf(ins)
			if rc == nil {
				return orm.RollRule{}
			}
			return orm.RollRule{Kind: rc.Rule, Rank: rc.Rank, LeadDays: rc.LeadDays, ExpiryDays: rc.ExpiryDays}
		})
	}
}

// RollConfigOf returns `markets.<label>.roll` of the market an instrument belongs to, nil when not configured.
func (s *State) RollConfigOf(ins *orm.Instrument) *config.RollConfig {
	if s == nil || s.Symbols == nil || s.ConfigView() == nil || ins == nil {
		return nil
	}
	if mc := s.Symbols.MarketFor(ins); mc != nil {
		if item := s.ConfigView().Markets[mc.Label]; item != nil {
			return item.Roll
		}
	}
	return nil
}

// BindRuntimeAccounts attaches the Runtime-owned account execution state.
// Wallets and strategies observe the same StakePctAmt values through it.
func (s *State) BindRuntimeAccounts(accounts *rtenv.AccountBook) {
	if s == nil {
		return
	}
	s.runtimeAccounts = accounts
}

// BindRuntimeOrders attaches the order state owned by this strategy runtime.
func (s *State) BindRuntimeOrders(orders *ormo.OrderState) {
	if s != nil {
		s.runtimeOrders = orders
	}
}

// sameEnv reports whether two Envs hold the same handles (the Env pointers themselves may differ: a runtime
// derives an Env when it swaps its markets before binding).
func sameEnv(a, b *rtenv.Env) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.Core == b.Core && a.Clock == b.Clock && a.Config == b.Config && a.Symbols == b.Symbols && a.Markets == b.Markets
}

// envUnbound reports whether no handle of the Env is set.
func envUnbound(e *rtenv.Env) bool {
	return e == nil || (e.Core == nil && e.Clock == nil && e.Config == nil && e.Symbols == nil && e.Markets == nil)
}

// CanBindRuntime reports whether this state is unbound or already belongs to
// the supplied runtime. It is used only during construction to prevent a
// state from being silently rebound across concurrent runtimes.
func (s *State) CanBindRuntime(env *rtenv.Env, accounts *rtenv.AccountBook, orders *ormo.OrderState) bool {
	if s == nil {
		return false
	}
	s.runtimeBindMu.Lock()
	defer s.runtimeBindMu.Unlock()
	return (envUnbound(s.runtimeEnv) || sameEnv(s.runtimeEnv, env)) &&
		(s.runtimeAccounts == nil || s.runtimeAccounts == accounts) &&
		(s.runtimeOrders == nil || s.runtimeOrders == orders)
}

// RuntimeBindingsMatch reports whether this state has already been bound by
// the composition root to exactly these runtime services. It intentionally
// does not mutate state: consumers such as biz.Trader must not race the root
// by attempting a second bind.
func (s *State) RuntimeBindingsMatch(env *rtenv.Env, accounts *rtenv.AccountBook, orders *ormo.OrderState) bool {
	if s == nil {
		return false
	}
	s.runtimeBindMu.Lock()
	defer s.runtimeBindMu.Unlock()
	return sameEnv(s.runtimeEnv, env) && s.runtimeAccounts == accounts && s.runtimeOrders == orders
}

// LockBindTx serializes one composition-root binding transaction across the strategy and order states bound
// together; the returned func releases it. It is never taken by trading callbacks.
func (s *State) LockBindTx() func() {
	s.bindTxMu.Lock()
	return s.bindTxMu.Unlock
}

// BindRuntimeOnce claims an unbound strategy state for one runtime. The
// composition root calls it before publishing the state; another root cannot
// overwrite the claim during that construction window.
func (s *State) BindRuntimeOnce(env *rtenv.Env, accounts *rtenv.AccountBook, orders *ormo.OrderState) bool {
	if s == nil {
		return false
	}
	s.runtimeBindMu.Lock()
	defer s.runtimeBindMu.Unlock()
	if !envUnbound(s.runtimeEnv) || s.runtimeAccounts != nil || s.runtimeOrders != nil {
		return sameEnv(s.runtimeEnv, env) && s.runtimeAccounts == accounts && s.runtimeOrders == orders
	}
	if env == nil {
		env = &rtenv.Env{}
	}
	s.runtimeEnv = env
	s.runtimeAccounts = accounts
	s.runtimeOrders = orders
	return true
}

// OpenOrdersSnapshot returns a cloned account-scoped order view when the
// runtime can establish that the view is authoritative. Backtests own their
// in-memory state; live runtimes require a successful account sync marker.
func (s *State) OpenOrdersSnapshot(account string) ([]*ormo.InOutOrder, bool) {
	if s == nil || s.runtimeOrders == nil || s.Core == nil || account == "" {
		return nil, false
	}
	if !s.Core.IsBacktest() && s.runtimeOrders.GetSyncStamp(account) <= 0 {
		return nil, false
	}
	orders, lock := s.runtimeOrders.GetOpenODs(account)
	lock.Lock()
	defer lock.Unlock()
	result := make([]*ormo.InOutOrder, 0, len(orders))
	for _, order := range orders {
		if order != nil {
			result = append(result, order.Clone())
		}
	}
	return result, true
}

// exchangeOf returns the venue whose market table and instrument rules serve an instrument: the venue of its
// market (the broker when the market has one, else the data venue). An instrument no market lists is served
// by the runtime's only market; with several markets it has no venue (nil).
func (s *State) exchangeOf(exs *orm.Instrument) banexg.Venue {
	if s == nil {
		return nil
	}
	if s.Symbols != nil && s.Symbols.Markets().Len() > 0 {
		return s.Symbols.PaperExchange(exs)
	}
	if s.Markets.Len() == 1 {
		return s.Markets.First().PaperExchange()
	}
	return nil
}

// marketOf returns the market of an instrument (see exchangeOf for the single-market fallback).
func (s *State) marketOf(exs *orm.Instrument) *exgmarket.MarketCtx {
	if s == nil {
		return nil
	}
	if s.Symbols != nil && s.Symbols.Markets().Len() > 0 {
		return s.Symbols.MarketFor(exs)
	}
	if s.Markets.Len() == 1 {
		return s.Markets.First()
	}
	return nil
}

// SetForbidJobs replaces the runtime's strategy admission rules. The caller
// owns the supplied map for the lifetime of this state.
func (s *State) SetForbidJobs(forbidJobs map[strat.EnvKey]map[string]bool) {
	if s == nil {
		return
	}
	lockJobsWriteForState(s)
	s.forbidJobs = forbidJobs
	if s.forbidJobs == nil {
		s.forbidJobs = make(map[strat.EnvKey]map[string]bool)
	}
	unlockJobsWriteForState(s)
}

func runtimeConfigFor(state *State) *config.Config {
	if state != nil {
		return state.ConfigView()
	}
	return nil
}

func runtimeCoreFor(state *State, coreState *core.State) *core.State {
	if coreState != nil {
		return coreState
	}
	if state != nil {
		return state.Core
	}
	return nil
}

// strictBacktestFor is used ONLY to pick a stable iteration order; every backtest uses one (issue 111), so it no
// longer depends on `bt_strict`.
func strictBacktestFor(state *State, coreState *core.State) bool {
	runtimeCore := runtimeCoreFor(state, coreState)
	return runtimeCore != nil && runtimeCore.IsBacktest()
}

func runtimeAccountsFor(state *State) map[string]*config.AccountConfig {
	if state != nil {
		if state.runtimeAccounts != nil {
			return state.runtimeAccounts.Map()
		}
		if state.ConfigView() == nil {
			return nil
		}
		accounts := state.ConfigView().Accounts
		if state.Core == nil || !state.Core.IsReal() {
			account := runtimeDefaultAccountFor(state)
			if account == "" {
				account = "default"
			}
			if selected, ok := accounts[account]; ok {
				return map[string]*config.AccountConfig{account: selected}
			}
			names := slices.Sorted(maps.Keys(accounts))
			for _, name := range names {
				if selected := accounts[name]; selected != nil {
					return map[string]*config.AccountConfig{account: selected}
				}
			}
			return map[string]*config.AccountConfig{account: {}}
		}
		return accounts
	}
	return nil
}

func runtimeDefaultAccountFor(state *State) string {
	if state == nil || state.ConfigView() == nil {
		return ""
	}
	accounts := state.ConfigView().Accounts
	if state.Core == nil || !state.Core.IsReal() {
		return "default"
	}
	names := slices.Sorted(maps.Keys(accounts))
	for _, name := range names {
		if account := accounts[name]; account != nil && !account.NoTrade {
			return name
		}
	}
	return ""
}

func runtimeTimeMSFor(state *State) int64 {
	if state != nil && state.Clock != nil {
		return state.Clock.TimeMS()
	}
	return 0
}

func runtimePoliciesFor(state *State) []*config.RunPolicyConfig {
	if cfg := runtimeConfigFor(state); cfg != nil {
		return cfg.TimeSeriesPolicies()
	}
	return nil
}

func (s *State) clearRefineCache() {
	if s == nil {
		return
	}
	s.refineMu.Lock()
	s.refineTF = make(map[string]map[string]string)
	s.strategyRefine = make(map[string]any)
	s.refineMu.Unlock()
}

// SetStrategyRefineTF records a strategy-level refine_tf selector on this runtime state
// (used when RunPolicyConfig.RefineTF in the outer config snapshot is unset) and clears
// any cached mapping for strategyName.
func (s *State) SetStrategyRefineTF(strategyName string, refine any) {
	if s == nil || strategyName == "" {
		return
	}
	s.refineMu.Lock()
	if s.strategyRefine == nil {
		s.strategyRefine = make(map[string]any)
	}
	if refine == nil {
		delete(s.strategyRefine, strategyName)
	} else {
		s.strategyRefine[strategyName] = refine
	}
	if s.refineTF != nil {
		delete(s.refineTF, strategyName)
	}
	s.refineMu.Unlock()
}

func (s *State) setStrategyRefineDefault(strategyName string, refine any) {
	if s == nil || strategyName == "" || refine == nil {
		return
	}
	s.refineMu.Lock()
	if s.strategyRefine == nil {
		s.strategyRefine = make(map[string]any)
	}
	prev, exists := s.strategyRefine[strategyName]
	s.strategyRefine[strategyName] = refine
	if (!exists || fmt.Sprintf("%v", prev) != fmt.Sprintf("%v", refine)) && s.refineTF != nil {
		delete(s.refineTF, strategyName)
	}
	s.refineMu.Unlock()
}

func (s *State) refineTimeFrame(strategyName, timeframe string) string {
	if s == nil {
		return timeframe
	}
	s.refineMu.RLock()
	if tfMap := s.refineTF[strategyName]; tfMap != nil {
		if refined := tfMap[timeframe]; refined != "" {
			s.refineMu.RUnlock()
			return refined
		}
	}
	fallbackRefine := s.strategyRefine[strategyName]
	s.refineMu.RUnlock()

	var refine any
	for _, policy := range runtimePoliciesFor(s) {
		if policy != nil && policy.ID() == strategyName {
			refine = policy.RefineTF
			break
		}
	}
	if refine == nil {
		refine = fallbackRefine
	}
	refined := runtimeRefineTimeFrame(refine, timeframe)
	s.refineMu.Lock()
	if s.refineTF == nil {
		s.refineTF = make(map[string]map[string]string)
	}
	if s.strategyRefine == nil {
		s.strategyRefine = make(map[string]any)
	}
	if s.refineTF[strategyName] == nil {
		s.refineTF[strategyName] = make(map[string]string)
	}
	s.refineTF[strategyName][timeframe] = refined
	s.refineMu.Unlock()
	return refined
}

// RefineTimeFrame returns the runtime-owned refined timeframe for a strategy.
func (s *State) RefineTimeFrame(strategyName, timeframe string) string {
	return s.refineTimeFrame(strategyName, timeframe)
}

func runtimeRefineTimeFrame(refine any, timeframe string) string {
	if timeframe == "1m" || refine == nil {
		return timeframe
	}
	refineText := strings.TrimSpace(fmt.Sprintf("%v", refine))
	if refineText == "" {
		return timeframe
	}
	if last := refineText[len(refineText)-1]; last >= 'A' {
		return refineText
	}
	parts := strings.Split(refineText, "-")
	start, end := 0, 0
	if len(parts) == 1 {
		start, _ = strconv.Atoi(parts[0])
		end = start
	} else if len(parts) == 2 {
		start, _ = strconv.Atoi(parts[0])
		end, _ = strconv.Atoi(parts[1])
	}
	if start <= 0 || end < start {
		return timeframe
	}
	preferred := map[int]string{
		60: "1m", 180: "3m", 300: "5m", 600: "10m", 900: "15m",
		3600: "1h", 7200: "2h", 14400: "4h", 28800: "8h", 43200: "12h",
		86400: "1d", 259200: "3d", 604800: "1w",
	}
	inSecs := utils2.TFToSecs(timeframe)
	refined := ""
	for rate := end; rate >= start; rate-- {
		if inSecs%rate == 0 {
			if tf, ok := preferred[inSecs/rate]; ok {
				refined = tf
				break
			}
		}
	}
	if refined == "" {
		minSecs := int(^uint(0) >> 1)
		for rate := end; rate >= start; rate-- {
			subSecs := int(float64(inSecs)/float64(rate) + 0.5)
			subSecs = int(utils2.AlignTfSecs(int64(subSecs), 60))
			if tf, ok := preferred[subSecs]; ok {
				refined = tf
				break
			}
			if subSecs < minSecs {
				minSecs = subSecs
			}
		}
		if refined == "" {
			for secs := 604800; secs >= 60; secs /= 2 {
				if secs <= minSecs {
					refined = preferred[secs]
					break
				}
			}
		}
	}
	if refined == "" {
		return timeframe
	}
	return refined
}

// RuntimeEnv returns the shared handles this state is bound to.
func (s *State) RuntimeEnv() *rtenv.Env {
	if s == nil {
		return nil
	}
	return s.runtimeEnv
}

// NewStateWithEnv creates strategy state and binds it to one runtime's Env.
func NewStateWithEnv(env *rtenv.Env) *State {
	state := NewState()
	state.BindEnv(env)
	return state
}

func (s *State) ensureMaps() {
	if s == nil {
		return
	}
	if s.versions == nil {
		s.versions = make(map[string]int)
	}
	if s.envs == nil {
		s.envs = make(map[strat.EnvKey]*ta.BarEnv)
	}
	if s.tmpEnvs == nil {
		s.tmpEnvs = make(map[strat.EnvKey]*ta.BarEnv)
	}
	if s.accJobs == nil {
		s.accJobs = make(map[string]map[strat.EnvKey]map[string]*strat.StratJob)
	}
	if s.accInfoJobs == nil {
		s.accInfoJobs = make(map[string]map[string]map[strat.JobKey]*strat.StratJob)
	}
	if s.pairStrats == nil {
		s.pairStrats = make(map[int32]map[string]*strat.TradeStrat)
	}
	if s.forbidJobs == nil {
		s.forbidJobs = make(map[strat.EnvKey]map[string]bool)
	}
	if s.wsSubJobs == nil {
		s.wsSubJobs = make(map[string]map[int32]map[*strat.StratJob]bool)
	}
	if s.AccOdSubs == nil {
		s.AccOdSubs = make(map[string][]strat.FnOdChange)
	}
	if s.AccFailOpens == nil {
		s.AccFailOpens = make(map[string]map[string]int)
	}
	if s.cacheStrats == nil {
		s.cacheStrats = make(map[string]*strat.TradeStrat)
	}
	if s.factories == nil {
		s.factories = strat.SnapshotStrategyFactories()
	}
	if s.policyFilters == nil {
		s.policyFilters = make(map[string][]goods.Filter)
	}
	if s.refineTF == nil {
		s.refineTF = make(map[string]map[string]string)
	}
	if s.strategyRefine == nil {
		s.strategyRefine = make(map[string]any)
	}
	s.accountMetricsMu.Lock()
	if s.accountPeakEquities == nil {
		s.accountPeakEquities = make(map[string]float64)
	}
	s.accountMetricsMu.Unlock()
}

// Reset clears only the receiver's mutable strategy state.
func (s *State) Reset() {
	if s == nil {
		return
	}
	s.inlineDerived.Reset()
	s.fin.Reset()
	lockJobsWriteForState(s)
	s.versions = make(map[string]int)
	s.accJobs = make(map[string]map[strat.EnvKey]map[string]*strat.StratJob)
	s.pairStrats = make(map[int32]map[string]*strat.TradeStrat)
	s.forbidJobs = make(map[strat.EnvKey]map[string]bool)
	s.wsSubJobs = make(map[string]map[int32]map[*strat.StratJob]bool)
	unlockJobsWriteForState(s)
	s.envMu.Lock()
	s.envs = make(map[strat.EnvKey]*ta.BarEnv)
	s.envMu.Unlock()
	s.tmpEnvLock.Lock()
	s.tmpEnvs = make(map[strat.EnvKey]*ta.BarEnv)
	s.tmpEnvLock.Unlock()

	lockInfoJobsWrite(s)
	s.accInfoJobs = make(map[string]map[string]map[strat.JobKey]*strat.StratJob)
	s.infoSnapshotDirty.Store(true)
	unlockInfoJobsWrite(s)

	s.orderSubLock.Lock()
	s.AccOdSubs = make(map[string][]strat.FnOdChange)
	s.stopFailSubs = nil
	s.orderSubLock.Unlock()
	s.failOpenLock.Lock()
	s.AccFailOpens = make(map[string]map[string]int)
	s.failOpenLock.Unlock()
	s.cacheMu.Lock()
	s.cacheStrats = make(map[string]*strat.TradeStrat)
	s.cacheMu.Unlock()
	s.infoJobsMu.Lock()
	s.policyMu.Lock()
	s.policyFilters = make(map[string][]goods.Filter)
	s.policyMu.Unlock()
	s.refineMu.Lock()
	s.refineTF = make(map[string]map[string]string)
	s.strategyRefine = make(map[string]any)
	s.refineMu.Unlock()
	s.infoJobsMu.Unlock()
	s.SetWsSubUnWatch(nil)
	s.pairHooksMu.Lock()
	s.pairHooks = PairUpdateHooks{}
	s.pairHooksMu.Unlock()
	s.accountMetricsMu.Lock()
	s.accountPeakEquities = make(map[string]float64)
	s.accountMetricsMu.Unlock()
}

// SetWsSubUnWatch binds the callback used to release runtime websocket
// subscriptions. Explicit callers use this accessor so pair rotation cannot
// race a trader shutdown while replacing the callback.
func (s *State) SetWsSubUnWatch(callback func(map[string][]int32)) {
	if s == nil {
		return
	}
	s.wsUnwatchMu.Lock()
	s.WsSubUnWatch = callback
	s.wsUnwatchMu.Unlock()
}

// WsSubUnWatchFunc returns the currently published unwatch callback.
func (s *State) WsSubUnWatchFunc() func(map[string][]int32) {
	if s == nil {
		return nil
	}
	s.wsUnwatchMu.RLock()
	callback := s.WsSubUnWatch
	s.wsUnwatchMu.RUnlock()
	return callback
}

// SetPairUpdateHooks binds pair rotation callbacks to this strategy state.
func (s *State) SetPairUpdateHooks(h PairUpdateHooks) {
	if s == nil {
		return
	}
	if h.Core == nil {
		h.Core = s.Core
	}
	if h.StrategyState == nil {
		h.StrategyState = s
	}
	if h.SymbolState == nil {
		h.SymbolState = s.Symbols
	}
	s.pairHooksMu.Lock()
	s.pairHooks = h
	s.pairHooksMu.Unlock()
}

// PairUpdateHooks returns the callbacks bound to this state.
func (s *State) PairUpdateHooks() PairUpdateHooks {
	if s == nil {
		return PairUpdateHooks{}
	}
	s.pairHooksMu.RLock()
	h := s.pairHooks
	s.pairHooksMu.RUnlock()
	return h
}

// Get returns a strategy registered for the instrument (sid) and strategy ID from the
// immutable registry snapshot.
func (s *State) Get(sid int32, stratID string) *strat.TradeStrat {
	if s == nil {
		return nil
	}
	strategies := s.PairStrategiesView()[sid]
	return strategies[stratID]
}

// GetStratPerf resolves performance configuration from this runtime's
// strategy registry and config snapshot.
func (s *State) GetStratPerf(sid int32, stratID string) *config.StratPerfConfig {
	if s == nil {
		return nil
	}
	if stgy := s.Get(sid, stratID); stgy != nil && stgy.Policy != nil && stgy.Policy.StratPerf != nil {
		return stgy.Policy.StratPerf
	}
	if s.ConfigView() != nil {
		return s.ConfigView().StratPerf
	}
	return nil
}

// OrderCallbacks returns the instance-owned order callback registry directly.
func (s *State) OrderCallbacks() map[string][]strat.FnOdChange {
	if s == nil {
		return nil
	}
	return s.AccOdSubs
}

// FailureCounters returns the instance-owned failed-entry counters directly.
func (s *State) FailureCounters() map[string]map[string]int {
	if s == nil {
		return nil
	}
	return s.AccFailOpens
}

// AddOdSub adds an order-status callback to this state.
func (s *State) AddOdSub(acc string, cb strat.FnOdChange) {
	if s == nil {
		return
	}
	s.orderSubLock.Lock()
	if s.AccOdSubs == nil {
		s.AccOdSubs = make(map[string][]strat.FnOdChange)
	}
	s.AccOdSubs[acc] = append(s.AccOdSubs[acc], cb)
	s.orderSubLock.Unlock()
}

// AddStopEditFailSub adds a callback for the stop or take-profit changes that were finally not applied.
func (s *State) AddStopEditFailSub(acc string, cb func(acc string, failure core.StopEditFailure)) {
	if s == nil {
		return
	}
	s.orderSubLock.Lock()
	if s.stopFailSubs == nil {
		s.stopFailSubs = make(map[string][]func(string, core.StopEditFailure))
	}
	s.stopFailSubs[acc] = append(s.stopFailSubs[acc], cb)
	s.orderSubLock.Unlock()
}

// AddAccFailOpen records one failed-entry reason for this state.
func (s *State) AddAccFailOpen(acc, tag string) {
	s.AddAccFailOpens(acc, tag, 1)
}

// AddAccFailOpens records failed-entry reasons for this state.
func (s *State) AddAccFailOpens(acc, tag string, num int) {
	if s == nil {
		return
	}
	s.failOpenLock.Lock()
	if s.AccFailOpens == nil {
		s.AccFailOpens = make(map[string]map[string]int)
	}
	tags := s.AccFailOpens[acc]
	if tags == nil {
		tags = make(map[string]int)
		s.AccFailOpens[acc] = tags
	}
	tags[tag] += num
	s.failOpenLock.Unlock()
}

// CachedStrategies returns the instance-owned strategy cache without a copy.
// Use GetCachedStrategy and SetCachedStrategy when concurrent cache access is
// possible.
func (s *State) CachedStrategies() map[string]*strat.TradeStrat {
	if s == nil {
		return nil
	}
	return s.cacheStrats
}

// GetCachedStrategy looks up one entry in the instance-owned strategy cache.
func (s *State) GetCachedStrategy(key string) (*strat.TradeStrat, bool) {
	if s == nil {
		return nil, false
	}
	s.cacheMu.Lock()
	stgy, ok := s.cacheStrats[key]
	s.cacheMu.Unlock()
	return stgy, ok
}

// SetCachedStrategy stores one entry in the instance-owned strategy cache.
func (s *State) SetCachedStrategy(key string, stgy *strat.TradeStrat) {
	if s == nil {
		return
	}
	s.cacheMu.Lock()
	if s.cacheStrats == nil {
		s.cacheStrats = make(map[string]*strat.TradeStrat)
	}
	s.cacheStrats[key] = stgy
	s.cacheMu.Unlock()
}

// NewStrategy builds a strategy in this state's cache; each state owns its
// strategy objects and their mutable policy/slice fields. It panics on a nil
// state or a rejected policy; use NewStrategyChecked for an error.
func (state *State) NewStrategy(pol *config.RunPolicyConfig) *strat.TradeStrat {
	if state == nil {
		panic(config.NewBadParamError("", "strategy state is required"))
	}
	stgy, badParam := state.newStrategy(pol)
	if badParam != nil {
		panic(badParam)
	}
	return stgy
}

// NewStrategyChecked constructs a strategy in state's isolated cache and returns
// a BadConfig error for an unknown strategy or rejected policy parameters.
// Genuine Go runtime.Error panics still propagate unchanged.
func (state *State) NewStrategyChecked(pol *config.RunPolicyConfig) (*strat.TradeStrat, *errs.Error) {
	if state == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "strategy state is required")
	}
	stgy, badParam := state.newStrategy(pol)
	if badParam != nil {
		return nil, badParam.BanError()
	}
	return stgy, nil
}

func (state *State) newStrategy(pol *config.RunPolicyConfig) (*strat.TradeStrat, *config.BadParamError) {
	// Serialize construction so concurrent requests for an equivalent policy
	// invoke the factory once and share the cached instance.
	state.strategyMakeMu.Lock()
	defer state.strategyMakeMu.Unlock()
	strat.PrepareStratPolicy(state, pol)
	key := pol.ID() + "\n" + pol.ToYaml()
	if stgy, ok := state.GetCachedStrategy(key); ok {
		if stgy != nil {
			if stgy.Policy != nil && stgy.Policy.RefineTF != nil {
				state.setStrategyRefineDefault(stgy.Name, stgy.Policy.RefineTF)
			} else if !stgy.RefineTF.IsZero() {
				state.setStrategyRefineDefault(stgy.Name, stgy.RefineTF.Selector())
			}
		}
		return stgy, nil
	}

	localPol := pol.Clone()
	state.ensureMaps()
	makeFn, ok := strat.LookupFactory(state, state.factories, localPol.Name)
	if !ok {
		return nil, config.NewBadParamError(localPol.ID(), "strategy not found: "+localPol.Name)
	}
	raw, badParam := strat.InvokeFactory(makeFn, localPol)
	if badParam != nil || raw == nil {
		return raw, badParam
	}
	stgy := strat.CloneTradeStrat(raw, localPol)
	stgy.Name = localPol.ID()
	if stgy.MinTfScore == 0 {
		stgy.MinTfScore = 0.75
	}
	if localPol.MinTfScore != nil {
		stgy.MinTfScore = *localPol.MinTfScore
	}
	if localPol.RefineTF == nil && !stgy.RefineTF.IsZero() {
		localPol.RefineTF = stgy.RefineTF.Selector()
	}
	stgy.Policy = localPol
	if localPol.RefineTF != nil {
		state.setStrategyRefineDefault(stgy.Name, localPol.RefineTF)
	}
	runtimeCfg := runtimeConfigFor(state)
	stgy.BindRuntime(runtimeCfg, state.runtimeAccounts, state.Core, state.Clock)
	if localPol.StakeRate > 0 {
		stgy.StakeRate = localPol.StakeRate
	}
	if localPol.OrderBarMax > 0 {
		stgy.OdBarMax = localPol.OrderBarMax
	}
	if len(localPol.RunTimeframes) > 0 {
		stgy.RunTimeFrames = append([]string(nil), localPol.RunTimeframes...)
	} else if len(stgy.RunTimeFrames) == 0 && len(stgy.TimeFrames) > 0 {
		stgy.RunTimeFrames = config.SplitTimeFrames(stgy.TimeFrames)
	} else if len(stgy.RunTimeFrames) == 0 && runtimeCfg != nil {
		stgy.RunTimeFrames = append([]string(nil), runtimeCfg.RunTimeframes...)
	}
	if localPol.StopLoss != nil {
		slRate, isFloat := localPol.StopLoss.(float64)
		if isFloat {
			if slRate > 0 {
				stgy.StopLoss = slRate
			} else if slRate < 0 {
				stgy.StopLoss = -slRate
				msg := NegStopMessage("stop_loss of policy "+localPol.Name, slRate)
				state.Core.Log().Warn("NEG_STOP_PARAM "+msg, zap.String("policy", localPol.Name))
				state.AddParamWarning(WarnNegStopParam, msg)
			}
		} else if slStr, ok := localPol.StopLoss.(string); ok {
			if strings.TrimSpace(slStr) != "" {
				var err error
				slStr = strings.TrimSpace(slStr)
				if strings.HasSuffix(slStr, "%") {
					slRate, err = strconv.ParseFloat(slStr[:len(slStr)-1], 64)
					slRate /= 100
				} else {
					slRate, err = strconv.ParseFloat(slStr, 64)
				}
				if err != nil {
					state.Core.Log().Error("invalid stop_loss", zap.String("policy", localPol.Name), zap.Error(err))
				} else if slRate > 0 {
					stgy.StopLoss = slRate
				} else if slRate < 0 {
					stgy.StopLoss = -slRate
					msg := NegStopMessage("stop_loss of policy "+localPol.Name, slRate)
					state.Core.Log().Warn("NEG_STOP_PARAM "+msg, zap.String("policy", localPol.Name))
					state.AddParamWarning(WarnNegStopParam, msg)
				}
			}
		} else if slInt, ok := localPol.StopLoss.(int); ok {
			if slInt != 0 {
				state.Core.Log().Error("stop_loss format error, expect to be 5% or 0.05", zap.String("policy", localPol.Name))
			}
		} else {
			state.Core.Log().Error("invalid stop_loss type, expect e.g.: 5% or 0.05", zap.String("policy", localPol.Name),
				zap.String("type", fmt.Sprintf("%T", localPol.StopLoss)))
		}
	}
	state.SetCachedStrategy(key, stgy)
	return stgy, nil
}
