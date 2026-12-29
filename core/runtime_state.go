package core

import (
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/internal/shutdown"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/sasha-s/go-deadlock"
	"go.uber.org/zap"
)

type admissionSnapshot struct {
	enabled map[int32]bool
}

// State owns the mutable core state for one Runtime. Process-scoped resources
// such as Cache are not owned by State. It is intentionally a concrete type so
// hot paths can use direct field access.
type State struct {
	// logger is bound before execution and never installed globally.
	logger  *zap.Logger
	logFile string
	// mode, env and the fields below are fixed at construction (see Option) and read without a lock.
	mode          Mode
	env           EnvKind
	startAt       int64
	numTaCache    int
	concurNum     int
	parallelOnBar bool
	netDisable    bool

	tFSecs map[string]int
	// markets are the configured markets of the runtime, in label order; set at construction.
	markets      []MarketRef
	checkWallets bool
	stgPairTfs   map[string]map[int32]string
	// pairs lists the sids of the admitted instruments; one symbol traded in two markets is two sids.
	pairs         []int32
	banPairsUntil map[int32]int64
	noEnterUntil  map[string]int64
	tfPairHits    map[string]map[int32]int
	jobPerfs      map[string]*JobPerf
	stratPerfSta  map[string]*PerfSta
	// bookkeeping of the score files (perf_file.go), guarded by flagsMu
	perfFallback    map[string]JobPerf // scores taken from a data directory's strat_perfs.yml
	perfDeleted     map[string]bool    // jobs removed with SetJobPerf(key, nil)
	perfWriteFailed bool
	perfFallbackSaw bool
	odBooks         map[int32]*banexg.OrderBook
	orderMatchTfs   map[string]bool
	// refineTfs are the timeframes orders are matched on in place of a strategy timeframe (refine_tf)
	refineTfs map[string]bool

	tfPairHitsLock deadlock.RWMutex
	lockOdMatch    sync.RWMutex
	stopAll        func()
	botRunning     bool

	ctx      context.Context
	cancel   context.CancelFunc
	fault    atomic.Pointer[error]
	stopOnce sync.Once
	exit     shutdown.Stack

	admissionMu sync.RWMutex
	admission   atomic.Pointer[admissionSnapshot]
	// flagsMu protects the frequently-read admission override maps and runtime
	// execution flags. The maps/fields remain concrete compatibility fields;
	// explicit runtime code uses the typed accessors below instead of racing on
	// direct access.
	flagsMu sync.RWMutex

	simOrderMu    sync.Mutex
	simOrderMatch atomic.Bool
	newNumInSim   atomic.Int64
}

// BeginSimOrderMatch serializes one runtime's simulated matching pass. The
// counter belongs to that pass, so concurrent accounts must not reset it.
func (s *State) BeginSimOrderMatch() {
	if s == nil {
		return
	}
	s.simOrderMu.Lock()
	s.newNumInSim.Store(0)
	s.simOrderMatch.Store(true)
}

func (s *State) EndSimOrderMatch() int {
	if s == nil {
		return 0
	}
	count := int(s.newNumInSim.Load())
	s.simOrderMatch.Store(false)
	s.simOrderMu.Unlock()
	return count
}

func (s *State) AddSimOrder() {
	if s != nil && s.simOrderMatch.Load() {
		s.newNumInSim.Add(1)
	}
}

func (s *State) NewSimOrderCount() int {
	if s == nil {
		return 0
	}
	return int(s.newNumInSim.Load())
}

// InSimOrderMatch reports whether this runtime is currently inside a simulated
// bar/sub-bar order-matching pass (including synchronous OnOrderChange callbacks).
func (s *State) InSimOrderMatch() bool {
	return s != nil && s.simOrderMatch.Load()
}

// Option configures a State at construction. Mode, environment and the hot-read
// settings are fixed afterwards, so readers need no lock.
type Option func(*State)

// WithMode sets the run mode.
func WithMode(mode Mode) Option { return func(s *State) { s.mode = mode } }

// WithEnv sets the run environment.
func WithEnv(env EnvKind) Option { return func(s *State) { s.env = env } }

// WithStartAt sets the run start time in milliseconds.
func WithStartAt(startAt int64) Option { return func(s *State) { s.startAt = startAt } }

// WithMarkets sets the configured market identities, in label order.
func WithMarkets(markets []MarketRef) Option { return func(s *State) { s.markets = markets } }

// WithLogger binds the runtime logger.
func WithLogger(logger *zap.Logger) Option { return func(s *State) { s.logger = logger } }

// WithNetDisable forbids network downloads for this runtime.
func WithNetDisable(disable bool) Option { return func(s *State) { s.netDisable = disable } }

// WithParallelOnBar lets the per-bar account callbacks of a backtest run in parallel.
func WithParallelOnBar(parallel bool) Option { return func(s *State) { s.parallelOnBar = parallel } }

// WithNumTaCache sets the indicator cache length (bars) of strategy environments.
func WithNumTaCache(num int) Option { return func(s *State) { s.numTaCache = num } }

// WithConcurNum sets the concurrency of data downloads and bulk reads.
func WithConcurNum(num int) Option { return func(s *State) { s.concurNum = num } }

// NewState creates a self-contained core state and derives a private
// cancellation context from parent.
func NewState(parent context.Context, opts ...Option) (*State, *errs.Error) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	state := &State{
		tFSecs:        make(map[string]int),
		stgPairTfs:    make(map[string]map[int32]string),
		banPairsUntil: make(map[int32]int64),
		noEnterUntil:  make(map[string]int64),
		tfPairHits:    make(map[string]map[int32]int),
		jobPerfs:      make(map[string]*JobPerf),
		stratPerfSta:  make(map[string]*PerfSta),
		odBooks:       make(map[int32]*banexg.OrderBook),
		orderMatchTfs: make(map[string]bool),
		numTaCache:    1500,
		concurNum:     2,
		ctx:           ctx,
		cancel:        cancel,
		botRunning:    true,
	}
	for _, opt := range opts {
		opt(state)
	}
	// goroutines started with lifecycle.Go on this context report their panics to the state
	state.ctx = goroutine.WithSink(ctx, state.failGoroutine)
	return state, nil
}

// failGoroutine is the goroutine.Sink of the state's context.
func (s *State) failGoroutine(_ string, err error) { s.Fail(err) }

// Fail records the first fatal background error of the runtime and cancels its context. The owner that waits on
// the context (live: the account loop, which then runs its orderly shutdown and returns Fault; backtest: the run
// loop) returns the error, so the process exits non-zero after state is persisted.
func (s *State) Fail(err error) {
	if s == nil || err == nil {
		return
	}
	s.fault.CompareAndSwap(nil, &err)
	if s.cancel != nil {
		s.cancel()
	}
}

// Fault returns the first error recorded by Fail, nil when the runtime has not failed.
func (s *State) Fault() error {
	if s == nil {
		return nil
	}
	if err := s.fault.Load(); err != nil {
		return *err
	}
	return nil
}

// NewStateWith creates a State with a background context, for derived and
// test states that have no parent runtime. Zero-value Options leave the
// defaults of NewState.
func NewStateWith(opts ...Option) *State {
	state, _ := NewState(context.Background(), opts...)
	return state
}

// SetMode and SetEnv change the run mode and environment of a State. They exist for composition-time
// adjustment and for tests; readers do not lock, so they must not race with a running Runtime.
func (s *State) SetMode(mode Mode) {
	if s != nil {
		s.mode = mode
	}
}

// SetEnv changes the run environment (see SetMode).
func (s *State) SetEnv(env EnvKind) {
	if s != nil {
		s.env = env
	}
}

// SetNetDisable changes the network switch (composition time and tests; see SetMode).
func (s *State) SetNetDisable(disable bool) {
	if s != nil {
		s.netDisable = disable
	}
}

// Mode is the run mode.
func (s *State) Mode() Mode {
	if s == nil {
		return ModeOther
	}
	return s.mode
}

// EnvKind is the run environment.
func (s *State) EnvKind() EnvKind {
	if s == nil {
		return EnvDryRun
	}
	return s.env
}

// IsLive reports a live run (real or dry_run account).
func (s *State) IsLive() bool { return s != nil && s.mode == ModeLive }

// IsBacktest reports a backtest run.
func (s *State) IsBacktest() bool { return s != nil && s.mode == ModeBacktest }

// IsReal reports a live run on a real account (environment other than dry_run).
func (s *State) IsReal() bool { return s != nil && s.mode == ModeLive && s.env != EnvDryRun }

// StartAt is the run start time in milliseconds.
func (s *State) StartAt() int64 {
	if s == nil {
		return 0
	}
	return s.startAt
}

// NetDisabled reports that network downloads are forbidden.
func (s *State) NetDisabled() bool { return s != nil && s.netDisable }

// ParallelOnBar reports that per-bar account callbacks may run in parallel.
func (s *State) ParallelOnBar() bool { return s != nil && s.parallelOnBar }

// NumTaCache is the indicator cache length (bars) of strategy environments.
func (s *State) NumTaCache() int {
	if s == nil {
		return 0
	}
	return s.numTaCache
}

// ConcurNum is the concurrency of data downloads and bulk reads.
func (s *State) ConcurNum() int {
	if s == nil {
		return 0
	}
	return s.concurNum
}

// Markets are the configured market identities, in label order.
func (s *State) Markets() []MarketRef {
	if s == nil {
		return nil
	}
	return s.markets
}

// SetMarkets replaces the market identities. It is a composition-time step (a runtime that fences its venue
// sessions republishes them before anything reads), not for concurrent use.
func (s *State) SetMarkets(markets []MarketRef) {
	if s != nil {
		s.markets = markets
	}
}

// LogFile is the path of the runtime log file ("" when logging to the console only).
func (s *State) LogFile() string {
	if s == nil {
		return ""
	}
	return s.logFile
}

// SetLogFile records the runtime log file path (composition time).
func (s *State) SetLogFile(path string) {
	if s != nil {
		s.logFile = path
	}
}

// SetLogger binds the runtime logger (composition time).
func (s *State) SetLogger(logger *zap.Logger) {
	if s != nil {
		s.logger = logger
	}
}

// SetStopAll registers the callback that Stop runs to end the whole run (a backtest ending itself, a live
// run shutting the process down).
func (s *State) SetStopAll(stop func()) {
	if s != nil {
		s.stopAll = stop
	}
}

// StopAllFunc returns the callback registered by SetStopAll (nil when none).
func (s *State) StopAllFunc() func() {
	if s == nil {
		return nil
	}
	return s.stopAll
}

// EnsureRuntimeMaps initializes the mutable map fields used by strategy and
// order processing. NewState already returns a fully initialized value, but
// this keeps a zero-value State usable when a caller embeds it in a larger
// runtime object or constructs it in a test.
func (s *State) EnsureRuntimeMaps() {
	if s == nil {
		return
	}
	// Zero-value States can be initialized after construction. Keep each map
	// under the same lock used by its accessors so a late initialization cannot
	// race a refresh or callback that is already using the State.
	s.flagsMu.Lock()
	if s.tFSecs == nil {
		s.tFSecs = make(map[string]int)
	}
	if s.stgPairTfs == nil {
		s.stgPairTfs = make(map[string]map[int32]string)
	}
	if s.banPairsUntil == nil {
		s.banPairsUntil = make(map[int32]int64)
	}
	if s.noEnterUntil == nil {
		s.noEnterUntil = make(map[string]int64)
	}
	if s.jobPerfs == nil {
		s.jobPerfs = make(map[string]*JobPerf)
	}
	if s.stratPerfSta == nil {
		s.stratPerfSta = make(map[string]*PerfSta)
	}
	s.flagsMu.Unlock()
	s.tfPairHitsLock.Lock()
	if s.tfPairHits == nil {
		s.tfPairHits = make(map[string]map[int32]int)
	}
	s.tfPairHitsLock.Unlock()
	s.lockOdMatch.Lock()
	if s.odBooks == nil {
		s.odBooks = make(map[int32]*banexg.OrderBook)
	}
	if s.orderMatchTfs == nil {
		s.orderMatchTfs = make(map[string]bool)
	}
	s.lockOdMatch.Unlock()
}

// IsBotRunning returns the execution flag owned by this Runtime. The public
// field remains for legacy construction compatibility; Runtime code should
// use this accessor so reads synchronize with SetBotRunning and Stop.
func (s *State) IsBotRunning() bool {
	if s == nil {
		return false
	}
	s.flagsMu.RLock()
	running := s.botRunning
	s.flagsMu.RUnlock()
	return running
}

// SetBotRunning updates the execution flag owned by this Runtime.
func (s *State) SetBotRunning(running bool) {
	if s == nil {
		return
	}
	s.flagsMu.Lock()
	s.botRunning = running
	s.flagsMu.Unlock()
}

// ShouldCheckWallets returns whether this Runtime should refresh wallets.
func (s *State) ShouldCheckWallets() bool {
	if s == nil {
		return false
	}
	s.flagsMu.RLock()
	check := s.checkWallets
	s.flagsMu.RUnlock()
	return check
}

// SetCheckWallets updates the wallet-refresh flag owned by this Runtime.
func (s *State) SetCheckWallets(check bool) {
	if s == nil {
		return
	}
	s.flagsMu.Lock()
	s.checkWallets = check
	s.flagsMu.Unlock()
}

// OnExit registers a callback for this Runtime. Callbacks run in reverse
// registration order; one that fails or panics does not skip the others.
// Registering after Stop runs the callback immediately so cleanup cannot be
// silently lost.
func (s *State) OnExit(call func()) {
	if s == nil || call == nil {
		return
	}
	s.logExit(s.exit.AddFunc(call))
}

// OnExitCtx is OnExit for a hook that takes the shutdown context and reports
// an error.
func (s *State) OnExitCtx(call shutdown.Hook) {
	if s == nil || call == nil {
		return
	}
	s.logExit(s.exit.Add(call))
}

// TryOnExitWait registers a join hook (a wait for goroutines) that Join runs after every OnExit hook. It reports
// false, without running call, once the join phase has finished.
func (s *State) TryOnExitWait(call shutdown.Hook) bool {
	if s == nil || call == nil {
		return true
	}
	return s.exit.TryAddJoin(call)
}

// JoinExit runs the join hooks of the exit stack, LIFO and once, until none are left and drained (the
// scheduler's completion signal, nil for none) is closed. Hooks get the shutdown context; errors are logged.
func (s *State) JoinExit(drained <-chan struct{}) {
	if s == nil {
		return
	}
	s.logExit(s.exit.Join(s.exitCtx(), drained))
}

func (s *State) logExit(err error) {
	if err != nil {
		log.Warn("shutdown hook failed", zap.Error(err))
	}
}

// PairEnabled reports whether a symbol belongs to this Runtime's active pair
// set. The hot path reads an immutable snapshot and never touches the legacy
// compatibility map.
func (s *State) PairEnabled(sid int32) bool {
	if s == nil {
		return false
	}
	snapshot := s.admission.Load()
	if snapshot == nil {
		s.admissionMu.Lock()
		snapshot = s.admission.Load()
		if snapshot == nil {
			snapshot = s.initAdmissionSnapshotLocked()
		}
		s.admissionMu.Unlock()
	}
	return snapshot.enabled[sid]
}

// SetPairs replaces the active pair snapshot and any additional symbols that
// remain eligible for order admission through explicit strategy policies.
func (s *State) SetPairs(pairs, additionalAllowed []int32) {
	if s == nil {
		return
	}
	enabled := make(map[int32]bool, len(pairs)+len(additionalAllowed))
	for _, pair := range pairs {
		enabled[pair] = true
	}
	for _, pair := range additionalAllowed {
		enabled[pair] = true
	}
	s.admissionMu.Lock()
	s.pairs = slices.Clone(pairs)
	s.publishAdmissionLocked(enabled)
	s.flagsMu.Lock()
	for pair := range s.banPairsUntil {
		if !enabled[pair] {
			delete(s.banPairsUntil, pair)
		}
	}
	s.flagsMu.Unlock()
	s.admissionMu.Unlock()
}

// SetAdmissionPair updates one pair by publishing a replacement snapshot.
// Enabled pairs are also retained in the compatibility Pairs slice.
func (s *State) SetAdmissionPair(sid int32, enabled bool) {
	if s == nil {
		return
	}
	s.admissionMu.Lock()
	current := s.admissionSnapshotLocked()
	next := maps.Clone(current.enabled)
	if next == nil {
		next = make(map[int32]bool)
	}
	next[sid] = enabled
	if enabled && !slices.Contains(s.pairs, sid) {
		s.pairs = append(s.pairs, sid)
	}
	s.publishAdmissionLocked(next)
	s.admissionMu.Unlock()
}

// SetAdmissionSnapshot updates the enabled state for the current compatibility
// pair set and publishes it atomically. Pairs absent from active are disabled.
func (s *State) SetAdmissionSnapshot(active map[int32]bool) {
	if s == nil {
		return
	}
	s.admissionMu.Lock()
	current := s.admissionSnapshotLocked()
	next := maps.Clone(current.enabled)
	if next == nil {
		next = make(map[int32]bool)
	}
	// Pairs is a public compatibility field. Include entries written there
	// before the first typed admission update instead of silently dropping
	// them when the initial snapshot was already published.
	for _, pair := range s.pairs {
		if _, ok := next[pair]; !ok {
			next[pair] = active[pair]
		}
	}
	for pair := range next {
		next[pair] = active[pair]
	}
	// A refresh can discover a pair that was not present in the previous
	// snapshot. Publish it as part of the same replacement and retain it in
	// the compatibility pair list when it is enabled.
	for pair, enabled := range active {
		if _, ok := next[pair]; !ok {
			next[pair] = enabled
		}
		if enabled && !slices.Contains(s.pairs, pair) {
			s.pairs = append(s.pairs, pair)
		}
	}
	s.publishAdmissionLocked(next)
	s.admissionMu.Unlock()
}

// AdmissionPairs returns a stable copy for low-frequency strategy updates.
func (s *State) AdmissionPairs() []int32 {
	if s == nil {
		return nil
	}
	s.admissionMu.RLock()
	pairs := slices.Clone(s.pairs)
	s.admissionMu.RUnlock()
	return pairs
}

// IsPairBanned reports and lazily clears a runtime pair ban. The map field is
// retained for source compatibility, but explicit hot paths should use this
// method so readers and pair refresh writers are synchronized.
func (s *State) IsPairBanned(sid int32, nowMS int64) bool {
	if s == nil {
		return false
	}
	s.flagsMu.Lock()
	until, ok := s.banPairsUntil[sid]
	if ok && nowMS >= until {
		delete(s.banPairsUntil, sid)
		ok = false
	}
	s.flagsMu.Unlock()
	return ok
}

// SetPairBanUntil updates one runtime pair ban. A non-positive value clears
// the current ban.
func (s *State) SetPairBanUntil(sid int32, untilMS int64) {
	if s == nil {
		return
	}
	s.flagsMu.Lock()
	if s.banPairsUntil == nil {
		s.banPairsUntil = make(map[int32]int64)
	}
	if untilMS <= 0 {
		delete(s.banPairsUntil, sid)
	} else {
		s.banPairsUntil[sid] = untilMS
	}
	s.flagsMu.Unlock()
}

// BannedPairs returns a stable list for low-frequency refresh and cleanup.
func (s *State) BannedPairs() []int32 {
	if s == nil {
		return nil
	}
	s.flagsMu.RLock()
	pairs := make([]int32, 0, len(s.banPairsUntil))
	for sid := range s.banPairsUntil {
		pairs = append(pairs, sid)
	}
	slices.Sort(pairs)
	s.flagsMu.RUnlock()
	return pairs
}

// NoEnterUntilFor reads the account trading switch owned by this runtime.
func (s *State) NoEnterUntilFor(account string) (int64, bool) {
	if s == nil {
		return 0, false
	}
	s.flagsMu.RLock()
	until, ok := s.noEnterUntil[account]
	s.flagsMu.RUnlock()
	return until, ok
}

// NoEnterUntilSnapshot returns a stable copy for low-frequency views.
func (s *State) NoEnterUntilSnapshot() map[string]int64 {
	if s == nil {
		return nil
	}
	s.flagsMu.RLock()
	result := maps.Clone(s.noEnterUntil)
	s.flagsMu.RUnlock()
	return result
}

// SetNoEnterUntil updates the account trading switch owned by this runtime.
// A non-positive value clears the switch.
func (s *State) SetNoEnterUntil(account string, untilMS int64) {
	if s == nil {
		return
	}
	s.flagsMu.Lock()
	s.setNoEnterUntilLocked(account, untilMS)
	s.flagsMu.Unlock()
}

// UpdateNoEnterUntil checks and updates the account switch under one lock.
// The callback must not call back into the runtime flags.
func (s *State) UpdateNoEnterUntil(account string, update func(current int64) (int64, bool)) {
	s.flagsMu.Lock()
	defer s.flagsMu.Unlock()
	s.updateNoEnterUntilLocked(account, update)
}

// TryUpdateNoEnterUntil reports whether the update callback ran without
// waiting for the runtime flags lock.
func (s *State) TryUpdateNoEnterUntil(account string, update func(current int64) (int64, bool)) bool {
	if !s.flagsMu.TryLock() {
		return false
	}
	defer s.flagsMu.Unlock()
	s.updateNoEnterUntilLocked(account, update)
	return true
}

func (s *State) updateNoEnterUntilLocked(account string, update func(current int64) (int64, bool)) {
	if untilMS, ok := update(s.noEnterUntil[account]); ok {
		s.setNoEnterUntilLocked(account, untilMS)
	}
}

func (s *State) setNoEnterUntilLocked(account string, untilMS int64) {
	if s.noEnterUntil == nil {
		s.noEnterUntil = make(map[string]int64)
	}
	if untilMS <= 0 {
		delete(s.noEnterUntil, account)
	} else {
		s.noEnterUntil[account] = untilMS
	}
}

// StrategyTimeFrame returns the timeframe assigned to a strategy/pair in this
// Runtime. The nested map stays concrete for compatibility, while callers do
// not need to retain a mutable map reference across callbacks.
func (s *State) StrategyTimeFrame(strategy string, sid int32) (string, bool) {
	if s == nil {
		return "", false
	}
	s.flagsMu.RLock()
	pairs := s.stgPairTfs[strategy]
	tf, ok := pairs[sid]
	s.flagsMu.RUnlock()
	return tf, ok
}

// StrategyTimeFramesSnapshot returns a deep copy of the runtime strategy
// timeframe index for low-frequency reports and diagnostics.
func (s *State) StrategyTimeFramesSnapshot() map[string]map[int32]string {
	if s == nil {
		return nil
	}
	s.flagsMu.RLock()
	result := make(map[string]map[int32]string, len(s.stgPairTfs))
	for strategy, pairs := range s.stgPairTfs {
		result[strategy] = maps.Clone(pairs)
	}
	s.flagsMu.RUnlock()
	return result
}

// SetStrategyTimeFrame records one strategy/pair timeframe under the runtime
// state lock. It is intended for pair admission updates and setup boundaries.
func (s *State) SetStrategyTimeFrame(strategy string, sid int32, timeframe string) {
	if s == nil {
		return
	}
	s.flagsMu.Lock()
	if s.stgPairTfs == nil {
		s.stgPairTfs = make(map[string]map[int32]string)
	}
	pairs := s.stgPairTfs[strategy]
	if pairs == nil {
		pairs = make(map[int32]string)
		s.stgPairTfs[strategy] = pairs
	}
	if timeframe == "" {
		delete(pairs, sid)
	} else {
		pairs[sid] = timeframe
	}
	s.flagsMu.Unlock()
}

// SetTimeFrameSeconds publishes one timeframe's duration in this Runtime.
func (s *State) SetTimeFrameSeconds(timeframe string, seconds int) {
	if s == nil {
		return
	}
	s.flagsMu.Lock()
	if s.tFSecs == nil {
		s.tFSecs = make(map[string]int)
	}
	if seconds <= 0 {
		delete(s.tFSecs, timeframe)
	} else {
		s.tFSecs[timeframe] = seconds
	}
	s.flagsMu.Unlock()
}

// TimeFrameSeconds reads one timeframe's duration from this Runtime.
func (s *State) TimeFrameSeconds(timeframe string) (int, bool) {
	if s == nil {
		return 0, false
	}
	s.flagsMu.RLock()
	seconds, ok := s.tFSecs[timeframe]
	s.flagsMu.RUnlock()
	return seconds, ok
}

// TimeFrameSecondsSnapshot returns a stable copy for setup/report consumers.
func (s *State) TimeFrameSecondsSnapshot() map[string]int {
	if s == nil {
		return nil
	}
	s.flagsMu.RLock()
	result := maps.Clone(s.tFSecs)
	s.flagsMu.RUnlock()
	return result
}

// ReplaceTimeFrameState publishes complete timeframe indexes after a strategy
// refresh has built them in private maps. The nested map is copied so callers
// cannot mutate Runtime state after this method returns.
func (s *State) ReplaceTimeFrameState(timeframes map[string]int, strategyPairs map[string]map[int32]string) {
	if s == nil {
		return
	}
	s.flagsMu.Lock()
	if timeframes == nil {
		timeframes = make(map[string]int)
	}
	if strategyPairs == nil {
		strategyPairs = make(map[string]map[int32]string)
	}
	s.tFSecs = maps.Clone(timeframes)
	s.stgPairTfs = make(map[string]map[int32]string, len(strategyPairs))
	for strategy, pairs := range strategyPairs {
		s.stgPairTfs[strategy] = maps.Clone(pairs)
	}
	s.flagsMu.Unlock()
}

func cloneJobPerf(perf *JobPerf) *JobPerf {
	if perf == nil {
		return nil
	}
	cp := *perf
	return &cp
}

func clonePerfSta(sta *PerfSta) *PerfSta {
	if sta == nil {
		return nil
	}
	cp := *sta
	if sta.Splits != nil {
		splits := *sta.Splits
		cp.Splits = &splits
	}
	return &cp
}

// JobPerf returns a copy of one runtime performance multiplier. Returning a
// value copy prevents callers from mutating the state after the lock is
// released.
func (s *State) JobPerf(key string) *JobPerf {
	if s == nil {
		return nil
	}
	s.flagsMu.RLock()
	result := cloneJobPerf(s.jobPerfs[key])
	s.flagsMu.RUnlock()
	return result
}

// JobPerfValue reads one runtime performance multiplier without allocating.
// Hot paths that only need the numeric fields should prefer this value form;
// JobPerf remains available for callers that need a pointer-shaped copy.
func (s *State) JobPerfValue(key string) (JobPerf, bool) {
	if s == nil {
		return JobPerf{}, false
	}
	s.flagsMu.RLock()
	perf := s.jobPerfs[key]
	if perf == nil {
		s.flagsMu.RUnlock()
		return JobPerf{}, false
	}
	result := *perf
	s.flagsMu.RUnlock()
	return result, true
}

// SetJobPerf replaces one runtime performance multiplier.
func (s *State) SetJobPerf(key string, perf *JobPerf) {
	if s == nil {
		return
	}
	s.flagsMu.Lock()
	if s.jobPerfs == nil {
		s.jobPerfs = make(map[string]*JobPerf)
	}
	if perf == nil {
		delete(s.jobPerfs, key)
		if s.perfDeleted == nil {
			s.perfDeleted = make(map[string]bool)
		}
		s.perfDeleted[key] = true
	} else {
		s.jobPerfs[key] = cloneJobPerf(perf)
	}
	s.flagsMu.Unlock()
}

// PerfSta returns a copy of one runtime strategy performance accumulator.
func (s *State) PerfSta(strategy string) *PerfSta {
	if s == nil {
		return nil
	}
	s.flagsMu.RLock()
	result := clonePerfSta(s.stratPerfSta[strategy])
	s.flagsMu.RUnlock()
	return result
}

// SetPerfSta replaces one runtime strategy performance accumulator.
func (s *State) SetPerfSta(strategy string, sta *PerfSta) {
	if s == nil {
		return
	}
	s.flagsMu.Lock()
	if s.stratPerfSta == nil {
		s.stratPerfSta = make(map[string]*PerfSta)
	}
	if sta == nil {
		delete(s.stratPerfSta, strategy)
	} else {
		s.stratPerfSta[strategy] = clonePerfSta(sta)
	}
	s.flagsMu.Unlock()
}

// JobPerfSnapshot returns copies of all multipliers whose key starts with
// prefix. It is used by score calculation while keeping map ownership inside
// the Runtime state.
func (s *State) JobPerfSnapshot(prefix string) []*JobPerf {
	if s == nil {
		return nil
	}
	s.flagsMu.RLock()
	result := make([]*JobPerf, 0, len(s.jobPerfs))
	for key, perf := range s.jobPerfs {
		if strings.HasPrefix(key, prefix) {
			result = append(result, cloneJobPerf(perf))
		}
	}
	s.flagsMu.RUnlock()
	return result
}

// PerformanceSnapshot returns owned copies of both runtime performance
// indexes for reports and persistence. It does not expose mutable map or
// pointer references after the state lock is released.
func (s *State) PerformanceSnapshot() (map[string]*JobPerf, map[string]*PerfSta) {
	if s == nil {
		return nil, nil
	}
	s.flagsMu.RLock()
	jobPerfs := make(map[string]*JobPerf, len(s.jobPerfs))
	for key, perf := range s.jobPerfs {
		jobPerfs[key] = cloneJobPerf(perf)
	}
	stratPerfSta := make(map[string]*PerfSta, len(s.stratPerfSta))
	for key, sta := range s.stratPerfSta {
		stratPerfSta[key] = clonePerfSta(sta)
	}
	s.flagsMu.RUnlock()
	return jobPerfs, stratPerfSta
}

// WithPerformance runs a short, synchronous update while holding the
// runtime performance lock. The maps are concrete and intended only for
// tightly-scoped domain calculations; callers must not retain them.
func (s *State) WithPerformance(fn func(map[string]*JobPerf, map[string]*PerfSta)) {
	if s == nil || fn == nil {
		return
	}
	s.flagsMu.Lock()
	if s.jobPerfs == nil {
		s.jobPerfs = make(map[string]*JobPerf)
	}
	if s.stratPerfSta == nil {
		s.stratPerfSta = make(map[string]*PerfSta)
	}
	fn(s.jobPerfs, s.stratPerfSta)
	s.flagsMu.Unlock()
}

func (s *State) admissionSnapshotLocked() *admissionSnapshot {
	if snapshot := s.admission.Load(); snapshot != nil {
		return snapshot
	}
	return s.initAdmissionSnapshotLocked()
}

func (s *State) initAdmissionSnapshotLocked() *admissionSnapshot {
	enabled := make(map[int32]bool, len(s.pairs))
	for _, sid := range s.pairs {
		enabled[sid] = true
	}
	snapshot := &admissionSnapshot{enabled: enabled}
	s.admission.Store(snapshot)
	return snapshot
}

// publishAdmissionLocked takes ownership of a newly built map. Callers never
// mutate it after publication; admission reads remain a single atomic load.
func (s *State) publishAdmissionLocked(enabled map[int32]bool) {
	s.admission.Store(&admissionSnapshot{enabled: enabled})
}

func (s *State) Context() context.Context {
	if s == nil {
		return nil
	}
	return s.ctx
}

func (s *State) Done() <-chan struct{} {
	if s == nil || s.ctx == nil {
		return nil
	}
	return s.ctx.Done()
}

func (s *State) Sleep(d time.Duration) bool {
	if s == nil || s.ctx == nil {
		time.Sleep(d)
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-s.ctx.Done():
		return false
	}
}

// GetOdBook reads this Runtime's order book cache without consulting the
// process-wide compatibility facade.
func (s *State) GetOdBook(sid int32) (*banexg.OrderBook, bool) {
	if s == nil {
		return nil, false
	}
	s.lockOdMatch.RLock()
	book, ok := s.odBooks[sid]
	s.lockOdMatch.RUnlock()
	return book, ok
}

// SetOdBook updates this Runtime's order book cache.
func (s *State) SetOdBook(sid int32, book *banexg.OrderBook) {
	if s == nil {
		return
	}
	s.lockOdMatch.Lock()
	if s.odBooks == nil {
		s.odBooks = make(map[int32]*banexg.OrderBook)
	}
	s.odBooks[sid] = book
	s.lockOdMatch.Unlock()
}

// OrderMatchEnabled reports whether this Runtime should match orders for a
// timeframe. The concrete map remains for compatibility, while the accessor
// makes its lock contract explicit to hot-path callers.
func (s *State) OrderMatchEnabled(timeFrame string) bool {
	if s == nil {
		return false
	}
	s.lockOdMatch.RLock()
	enabled := s.orderMatchTfs[timeFrame]
	s.lockOdMatch.RUnlock()
	return enabled
}

// OrderMatchTfsSnapshot returns a stable copy of this Runtime's order-match
// policy. The returned map may be retained by reports without holding state
// locks.
func (s *State) OrderMatchTfsSnapshot() map[string]bool {
	if s == nil {
		return nil
	}
	s.lockOdMatch.RLock()
	result := maps.Clone(s.orderMatchTfs)
	s.lockOdMatch.RUnlock()
	return result
}

// MarkRefineTimeFrame records that orders are matched on timeFrame in place of a coarser strategy timeframe
// (refine_tf): its bars are sub-bars of the strategy's, not a timeframe the strategy subscribed itself.
func (s *State) MarkRefineTimeFrame(timeFrame string) {
	if s == nil {
		return
	}
	s.lockOdMatch.Lock()
	if s.refineTfs == nil {
		s.refineTfs = make(map[string]bool)
	}
	s.refineTfs[timeFrame] = true
	s.lockOdMatch.Unlock()
}

// IsRefineTimeFrame reports whether timeFrame was marked by MarkRefineTimeFrame.
func (s *State) IsRefineTimeFrame(timeFrame string) bool {
	if s == nil {
		return false
	}
	s.lockOdMatch.RLock()
	defer s.lockOdMatch.RUnlock()
	return s.refineTfs[timeFrame]
}

// SetOrderMatchEnabled updates one Runtime order-match flag.
func (s *State) SetOrderMatchEnabled(timeFrame string, enabled bool) {
	if s == nil {
		return
	}
	s.lockOdMatch.Lock()
	if s.orderMatchTfs == nil {
		s.orderMatchTfs = make(map[string]bool)
	}
	s.orderMatchTfs[timeFrame] = enabled
	s.lockOdMatch.Unlock()
}

// ReplaceOrderMatchTfs publishes a complete order-match policy while keeping
// the concrete map private to the Runtime state boundary.
func (s *State) ReplaceOrderMatchTfs(flags map[string]bool) {
	if s == nil {
		return
	}
	s.lockOdMatch.Lock()
	s.orderMatchTfs = maps.Clone(flags)
	if s.orderMatchTfs == nil {
		s.orderMatchTfs = make(map[string]bool)
	}
	s.lockOdMatch.Unlock()
}

// AddTfPairHits records websocket bars in this Runtime's typed counters.
func (s *State) AddTfPairHits(timeFrame string, sid int32, count int) {
	if s == nil || count == 0 {
		return
	}
	s.tfPairHitsLock.Lock()
	if s.tfPairHits == nil {
		s.tfPairHits = make(map[string]map[int32]int)
	}
	hits := s.tfPairHits[timeFrame]
	if hits == nil {
		hits = make(map[int32]int)
		s.tfPairHits[timeFrame] = hits
	}
	hits[sid] += count
	s.tfPairHitsLock.Unlock()
}

// DrainTfPairHits atomically takes the current hit counters and starts a new
// set. This keeps summary/report code from retaining the mutable nested maps.
func (s *State) DrainTfPairHits() map[string]map[int32]int {
	if s == nil {
		return nil
	}
	s.tfPairHitsLock.Lock()
	result := make(map[string]map[int32]int, len(s.tfPairHits))
	for timeframe, pairs := range s.tfPairHits {
		result[timeframe] = maps.Clone(pairs)
	}
	s.tfPairHits = make(map[string]map[int32]int)
	s.tfPairHitsLock.Unlock()
	return result
}

// Stop is idempotent and only affects this State.
func (s *State) Stop() {
	if s == nil {
		return
	}
	var stopAll func()
	s.stopOnce.Do(func() {
		if s.cancel != nil {
			s.cancel()
		}
		stopAll = s.stopAll
		s.SetBotRunning(false)
	})
	if stopAll != nil {
		stopAll()
	}
	s.logExit(s.exit.Run(s.exitCtx()))
}

// exitCtx is the context shutdown hooks run on: the state's values without its cancellation, since the
// state ctx is already cancelled when Stop runs them.
func (s *State) exitCtx() context.Context {
	if s.ctx == nil {
		return context.TODO()
	}
	return context.WithoutCancel(s.ctx)
}

// ExitContext is the context shutdown and join hooks run on.
func (s *State) ExitContext() context.Context { return s.exitCtx() }

func (s *State) Close() {
	if s == nil {
		return
	}
	s.Stop()
}
