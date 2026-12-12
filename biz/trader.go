package biz

import (
	"github.com/banbox/banbot/series"
	"context"
	"fmt"
	"math"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/banbox/banbot/com"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	ta "github.com/banbox/banta"
	"github.com/sasha-s/go-deadlock"
	"go.uber.org/zap"
)

type Trader struct {
	// Keep Trader copyable: callers pass it by value. The pointer is accessed
	// atomically so a zero-value Trader can still lazily initialize its queue.
	batchState unsafe.Pointer
	derived    unsafe.Pointer
	runtime    *RuntimeDeps
}

// runtimeDepsBindMu makes the cold-path composition step transactional across
// the separately owned strategy and order states. It is never used by trading
// callbacks or other runtime hot paths.
var runtimeDepsBindMu sync.Mutex

// RuntimeDeps is the mutable runtime state consumed directly by Trader.
// Each explicit trader owns its strategy, order, trading, market, and clock
// state. A trader without RuntimeDeps has no state: its entry points fail.
type RuntimeDeps struct {
	HubOrderBridge    *HubOrderBridgeConfig
	SharedExecution   *execution.SharedAccountBorrow
	SharedOrderBridge *SharedOrderBridgeConfig
	Core              *core.State
	Clock             *btime.ClockState
	Market            *com.MarketState
	Batch             *strat.BatchState
	Strategies        *strat.State
	Orders            *ormo.OrderState
	Trading           *TradingState
	Config            *config.Snapshot
	// Accounts is the execution-facing account map owned by the runtime root.
	// Config remains immutable input; wallet and strategy state share this map.
	Accounts map[string]*config.AccountConfig
	// AccountsMu protects mutable execution fields (currently StakePctAmt) in
	// Accounts. The composition root owns the lock and passes the same pointer
	// to Trader, Wallet, and Strategy.
	AccountsMu *sync.RWMutex
	Symbols    *orm.Catalog
	Catalog    *data.DataSourceCatalog
	Callbacks  data.CallbackTracker
	Storage    *orm.Storage
	// CorpActions reads the stored corporate actions of an instrument with ex time in [startMS, endMS); nil reads
	// Storage. The embedded Hub account uses it to catch up ex-dates that passed while the process was stopped.
	CorpActions func(ctx context.Context, sid int32, startMS, endMS int64) ([]*orm.CorpAction, error)
	// Markets are the runtime's markets. A venue is reached from an instrument through Symbols.MarketFor (data
	// venue, trading venue, paper rules) or from an account through Markets.AccountExchange.
	Markets   *exg.Markets
	Scheduler com.Scheduler
	// Notifications delivers runtime notifications (nil drops them). The runtime assembly injects the
	// rpc session; biz never imports rpc.
	Notifications notify.Notifier
	// ScriptCommands binds the script provider of the bot command table (nil: no bot commands).
	ScriptCommands notify.ScriptBinder
	// NotificationTester runs the settings-page delivery test of the configured channels (nil: unsupported).
	NotificationTester NotificationTester
	Dump               *orm.DumpSink
	DefaultAccount     string
}

// ConfigView returns the immutable configuration owned by this runtime. A
// nil result is intentional for an explicitly constructed runtime without a
// configuration; callers must not substitute the process-wide config there.
func (d *RuntimeDeps) ConfigView() *config.Config {
	if d == nil || d.Config == nil {
		return nil
	}
	return d.Config.View()
}

// StrictBacktest reports the execution policy bound to this runtime (false
// without runtime dependencies).
func (d *RuntimeDeps) StrictBacktest() bool {
	if d == nil {
		return false
	}
	cfg := d.ConfigView()
	return d.Core != nil && d.Core.BackTestMode && cfg != nil && cfg.BTStrict
}

// OrderedBacktest reports whether this runtime is a backtest, in which every fill-relevant iteration uses a stable
// order regardless of `bt_strict` (see config.OrderedBacktest).
func (d *RuntimeDeps) OrderedBacktest() bool {
	if d == nil {
		return false
	}
	return d.Core != nil && d.Core.BackTestMode
}

// StrictHistoricalReplay reports the legacy order-metric compatibility mode
// using only this runtime's configuration snapshot.
func (d *RuntimeDeps) StrictHistoricalReplay() bool {
	if d == nil {
		return false
	}
	cfg := d.ConfigView()
	return d.StrictBacktest() && cfg != nil && cfg.BTNoKlineDownload && cfg.HistoricalCoverage != nil
}

// AccountConfigs returns the execution accounts owned by this runtime.
func (d *RuntimeDeps) AccountConfigs() map[string]*config.AccountConfig {
	if d == nil {
		return nil
	}
	return d.Accounts
}

type parallelError struct {
	key string
	err *errs.Error
}

func selectParallelError(errCh <-chan parallelError) *errs.Error {
	var selected parallelError
	for result := range errCh {
		if result.err != nil && (selected.err == nil || result.key < selected.key) {
			selected = result
		}
	}
	return selected.err
}

// NewTraderWithRuntimeDeps binds a complete runtime to a Trader. Runtime
// roots own construction; this function never supplies missing state.
func NewTraderWithRuntimeDeps(deps RuntimeDeps) (Trader, *errs.Error) {
	if err := validateTraderRuntimeDeps(deps); err != nil {
		return Trader{}, err
	}
	if !deps.Orders.RuntimeBindingsMatch(deps.Core, deps.Clock, deps.Market.Prices, nil, deps.ConfigView()) {
		return Trader{}, errs.NewMsg(core.ErrBadConfig, "order state is not bound to this runtime")
	}
	if !deps.Strategies.RuntimeBindingsMatch(deps.Core, deps.Clock, deps.ConfigView(), deps.Symbols, deps.Markets, deps.AccountsMu, deps.Orders) {
		return Trader{}, errs.NewMsg(core.ErrBadConfig, "strategy state is not bound to this runtime")
	}
	if !deps.Strategies.OrderProcessorBindingsMatch(deps.Trading, deps.DefaultAccount) {
		return Trader{}, errs.NewMsg(core.ErrBadConfig, "strategy order processor is not bound to this runtime")
	}
	return Trader{batchState: unsafe.Pointer(deps.Batch), runtime: &deps}, nil
}

// BindRuntimeDeps is the one-time composition-root binding step for the
// strategy and order states. Trader deliberately only verifies this binding;
// moving the mutation here keeps a partially assembled dependency value from
// being completed invisibly by a downstream consumer.
func BindRuntimeDeps(deps RuntimeDeps) *errs.Error {
	if err := validateRuntimeStateBindings(deps); err != nil {
		return err
	}
	runtimeDepsBindMu.Lock()
	defer runtimeDepsBindMu.Unlock()
	if deps.Strategies.RuntimeBindingsMatch(deps.Core, deps.Clock, deps.ConfigView(), deps.Symbols, deps.Markets, deps.AccountsMu, deps.Orders) &&
		deps.Orders.RuntimeBindingsMatch(deps.Core, deps.Clock, deps.Market.Prices, nil, deps.ConfigView()) {
		return bindRuntimeOrderProcessor(deps)
	}
	if !deps.Strategies.CanBindRuntime(deps.Core, deps.Clock, deps.ConfigView(), deps.Symbols, deps.Markets, deps.AccountsMu, deps.Orders) {
		return errs.NewMsg(core.ErrBadConfig, "strategy state is already bound to another runtime")
	}
	if !deps.Orders.CanBindRuntime(deps.Core, deps.Clock, deps.Market.Prices, nil, deps.ConfigView()) {
		return errs.NewMsg(core.ErrBadConfig, "order state is already bound to another runtime")
	}
	if !deps.Strategies.BindRuntimeOnce(deps.Core, deps.Clock, deps.ConfigView(), deps.Symbols, deps.Markets, deps.Accounts, deps.AccountsMu, deps.Orders) {
		return errs.NewMsg(core.ErrBadConfig, "strategy state changed while binding runtime")
	}
	if !deps.Orders.BindRuntimeOnce(deps.Core, deps.Clock, deps.Market.Prices, nil, deps.ConfigView()) {
		return errs.NewMsg(core.ErrBadConfig, "order state changed while binding runtime")
	}
	if deps.Symbols.Markets() == nil {
		// a catalog the composition root did not bind yet: instruments reach their market through it
		deps.Symbols.BindMarkets(deps.Markets)
	}
	// an order reaches its venue from its symbol: the venue of the instrument's market
	deps.Orders.BindVenues(deps.Symbols.SIDPaperExchange)
	if err := bindRuntimeOrderProcessor(deps); err != nil {
		return err
	}
	if cfg := deps.ConfigView(); cfg != nil {
		if deps.Config.DataDir != "" {
			deps.Orders.BindTradesPath(filepath.Join(deps.Config.DataDir, fmt.Sprintf("orders_%s.db", cfg.Name)))
		}
		deps.Orders.BindExecutionOptions(ormo.ExecutionOptions{
			StrictBacktest:     deps.StrictBacktest(),
			LegacyOrderMetrics: deps.StrictHistoricalReplay() && cfg.BTLegacyOrderMetrics,
		})
	}
	for account := range deps.Accounts {
		deps.Strategies.EnsureAccount(account)
	}
	return nil
}

func validateTraderRuntimeDeps(deps RuntimeDeps) *errs.Error {
	if err := validateRuntimeStateBindings(deps); err != nil {
		return err
	}
	missing := make([]string, 0, 6)
	if deps.Batch == nil {
		missing = append(missing, "batch state")
	}
	if deps.Trading == nil {
		missing = append(missing, "trading state")
	}
	if deps.Config == nil || deps.Config.View() == nil {
		missing = append(missing, "config")
	}
	if deps.Accounts == nil {
		missing = append(missing, "accounts")
	}
	if deps.AccountsMu == nil {
		missing = append(missing, "accounts lock")
	}
	if deps.Markets.Len() == 0 {
		missing = append(missing, "markets")
	}
	if deps.DefaultAccount == "" {
		missing = append(missing, "default account")
	}
	if len(missing) > 0 {
		return errs.NewMsg(core.ErrBadConfig, "runtime trader requires %s", strings.Join(missing, ", "))
	}
	return nil
}

// requireRuntimeDeps is for explicit constructors that cannot return an
// error. A missing dependency is a composition error, so continuing would
// otherwise create a manager backed by an incomplete copy of RuntimeDeps.
func requireRuntimeDeps(deps RuntimeDeps) {
	if err := validateTraderRuntimeDeps(deps); err != nil {
		panic(err)
	}
}

func validateRuntimeStateBindings(deps RuntimeDeps) *errs.Error {
	missing := make([]string, 0, 6)
	if deps.Core == nil {
		missing = append(missing, "core")
	}
	if deps.Clock == nil {
		missing = append(missing, "clock")
	}
	if deps.Market == nil || deps.Market.Prices == nil {
		missing = append(missing, "market prices")
	}
	if deps.Strategies == nil {
		missing = append(missing, "strategy state")
	}
	if deps.Orders == nil {
		missing = append(missing, "order state")
	}
	if deps.Symbols == nil {
		missing = append(missing, "symbol state")
	}
	if len(missing) > 0 {
		return errs.NewMsg(core.ErrBadConfig, "runtime state binding requires %s", strings.Join(missing, ", "))
	}
	return nil
}

// RuntimeDependencies reports the explicit dependencies, or nil for legacy
// and zero-value traders.
func (t *Trader) RuntimeDependencies() *RuntimeDeps {
	if t == nil {
		return nil
	}
	return t.runtime
}

func (t *Trader) strategyState() *strat.State {
	if t == nil || t.runtime == nil {
		return nil
	}
	if t.runtime.Strategies == nil {
		return nil
	}
	return t.runtime.Strategies
}

func (t *Trader) strategyEnv(key strat.EnvKey) (*ta.BarEnv, bool) {
	if state := t.strategyState(); state != nil {
		return state.Env(key)
	}
	return nil, false
}

func (t *Trader) accountName(account string) string {
	if t != nil && t.runtime != nil {
		return t.runtime.accountKey(account)
	}
	return account
}

func (t *Trader) orderManager(account string) IOrderMgr {
	if t != nil && t.runtime != nil && t.runtime.Trading != nil {
		return t.runtime.Trading.OrderManager(t.accountName(account))
	}
	return nil
}

func (t *Trader) openOrders(account string) (map[int64]*ormo.InOutOrder, *deadlock.Mutex) {
	if t != nil && t.runtime != nil && t.runtime.Orders != nil {
		return t.runtime.Orders.GetOpenODs(t.accountName(account))
	}
	return map[int64]*ormo.InOutOrder{}, &deadlock.Mutex{}
}

func (t *Trader) BatchState() *strat.BatchState {
	if t == nil {
		return nil
	}
	if state := (*strat.BatchState)(atomic.LoadPointer(&t.batchState)); state != nil {
		return state
	}
	state := strat.NewBatchState()
	if atomic.CompareAndSwapPointer(&t.batchState, nil, unsafe.Pointer(state)) {
		return state
	}
	return (*strat.BatchState)(atomic.LoadPointer(&t.batchState))
}

func (t *Trader) coreState() *core.State {
	if t != nil && t.runtime != nil {
		return t.runtime.Core
	}
	return nil
}

func (t *Trader) clockState() *btime.ClockState {
	if t != nil && t.runtime != nil {
		return t.runtime.Clock
	}
	return nil
}

func (t *Trader) marketState() *com.MarketState {
	if t != nil && t.runtime != nil {
		return t.runtime.Market
	}
	return nil
}

func (t *Trader) bindJobRuntime(job *strat.StratJob) {
	if job == nil || t == nil || t.runtime == nil {
		return
	}
	var prices *com.PriceState
	if t.runtime.Market != nil {
		prices = t.runtime.Market.Prices
	}
	job.BindRuntimeMarket(prices, t.runtime.Clock)
}

func (t *Trader) TimeMS() int64 {
	if clock := t.clockState(); clock != nil {
		return clock.TimeMS()
	}
	return 0
}

func (t *Trader) SetTimeMS(timeMS int64) {
	if clock := t.clockState(); clock != nil {
		clock.SetTimeMS(timeMS)
	}
}

func (t *Trader) liveMode() bool {
	if state := t.coreState(); state != nil {
		return state.LiveMode
	}
	return false
}

func (t *Trader) parallelOnBar() bool {
	if state := t.coreState(); state != nil {
		return state.ParallelOnBar
	}
	return false
}

func (t *Trader) setBotRunning(running bool) {
	if state := t.coreState(); state != nil {
		state.SetBotRunning(running)
	}
}

// ResolveDataSeriesSymbol resolves a series through the symbol catalog owned
// by this trader's runtime; a trader without runtime dependencies is rejected.
func (t *Trader) ResolveDataSeriesSymbol(evt *orm.DataSeries) (*orm.Instrument, *errs.Error) {
	if evt == nil {
		return nil, nil
	}
	if t == nil || t.runtime == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime dependencies are required to resolve a data series")
	}
	deps := t.runtime
	if deps.Symbols == nil && evt.Ins == nil {
		return nil, invalidRuntimeSeriesSymbol(evt)
	}
	exs := orm.ResolveSeriesExSymbolWithSymbolState(deps.Symbols, evt)
	if exs == nil {
		return nil, invalidRuntimeSeriesSymbol(evt)
	}

	// A typed SID is meaningful only inside the supplied symbol state. When an
	// event carries a symbol too, compare its logical identity before replacing
	// it with the state-owned canonical value.
	sid := evt.Sid
	if sid == 0 {
		sid = exs.ID
	}
	if sid > 0 {
		if deps.Symbols == nil {
			return nil, invalidRuntimeSeriesSymbol(evt)
		}
		owned := deps.Symbols.BySID(sid)
		if owned == nil || !sameRuntimeSymbol(owned, exs) {
			return nil, invalidRuntimeSeriesSymbol(evt)
		}
		exs = owned
	}
	if deps.Symbols == nil && exs.ID > 0 {
		return nil, invalidRuntimeSeriesSymbol(evt)
	}
	// A scoped instrument must be the catalog's; a scope-less one is a SID-only series of a custom source and
	// has no venue or market to check (the catalog gives every instrument a kind, so the kind says nothing here).
	if exs.Scope != "" && (deps.Symbols == nil || deps.Symbols.Get(exs.Scope, exs.Symbol) == nil) {
		return nil, invalidRuntimeSeriesSymbol(evt)
	}
	if state := t.coreState(); state != nil {
		// The venue part: one of the runtime's venues must list the instrument (scoped to it or aliased by it).
		if exs.Scope != "" && !deps.onRuntimeVenue(exs) {
			return nil, invalidRuntimeSeriesSymbol(evt)
		}
		// The market part: an instrument outside every market is only a back-test kline reference.
		// (scope, symbol) is unique in the catalog, so such a reference cannot shadow a market's symbol.
		if exs.Scope != "" && deps.outsideMarkets(exs) {
			if !state.BackTestMode ||
				orm.NormalizeSeriesSource(evt.Source) != orm.SeriesSourceKline || !evt.HasOHLCV() {
				return nil, invalidRuntimeSeriesSymbol(evt)
			}
		}
	}
	evt.Ins = exs
	if evt.Sid == 0 && exs.ID > 0 {
		evt.Sid = exs.ID
	}
	return exs, nil
}

// IsAuxiliaryMarketSeries classifies the event before backtest accounting.
// FeedDataSeries still verifies the event against the owned symbol catalog.
func (t *Trader) IsAuxiliaryMarketSeries(evt *orm.DataSeries) bool {
	if t == nil || t.runtime == nil || evt == nil {
		return false
	}
	if evt.Sid > 0 && t.runtime.Symbols != nil {
		if owned := t.runtime.Symbols.BySID(evt.Sid); owned != nil {
			return t.runtime.outsideMarkets(owned)
		}
	}
	return t.runtime.outsideMarkets(evt.Ins)
}

// onRuntimeVenue reports whether a venue of the runtime's markets lists the instrument. A runtime without
// markets has no venue to check against.
func (d *RuntimeDeps) onRuntimeVenue(exs *orm.Instrument) bool {
	if d == nil || d.Symbols == nil || d.Markets.Len() == 0 {
		return true
	}
	for _, venue := range d.Markets.Venues() {
		if d.Symbols.OnVenue(exs, venue.ID) {
			return true
		}
	}
	return false
}

// outsideMarkets reports whether an instrument with a market type belongs to no market of the runtime: it is
// reference data (never traded, never part of back-test accounting).
func (d *RuntimeDeps) outsideMarkets(exs *orm.Instrument) bool {
	if d == nil || d.Symbols == nil || exs == nil || exs.Kind == "" || d.Symbols.Markets().Len() == 0 {
		return false
	}
	return d.Symbols.MarketOf(exs) == nil
}

func invalidRuntimeSeriesSymbol(evt *orm.DataSeries) *errs.Error {
	return errs.NewMsg(core.ErrInvalidSymbol, "series sid %d is not valid for runtime symbol state", evt.Sid)
}

func sameRuntimeSymbol(owned, actual *orm.Instrument) bool {
	if owned == nil || actual == nil || (actual.ID > 0 && owned.ID != actual.ID) || owned.Symbol != actual.Symbol {
		return false
	}
	if actual.Scope != "" && actual.Scope != owned.Scope {
		return false
	}
	return actual.Kind == "" || actual.Kind == owned.Kind && actual.Inverse == owned.Inverse
}

func (t *Trader) seriesSymbol(evt *orm.DataSeries) string {
	if evt == nil {
		return ""
	}
	if evt.Ins == nil {
		return ""
	}
	return evt.Ins.Symbol
}

func (t *Trader) OnEnvSeries(evt *orm.DataSeries) (*ta.BarEnv, *errs.Error) {
	if evt == nil {
		return nil, nil
	}
	exs, errSymbol := t.ResolveDataSeriesSymbol(evt)
	if errSymbol != nil {
		return nil, errSymbol
	}
	if exs == nil {
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "series sid %d not found", evt.Sid)
	}
	envKey := strat.Key(exs, evt.TimeFrame)
	if t.strategyState() == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime strategy state is required for data series")
	}
	env, ok := t.strategyEnv(envKey)
	if !ok {
		// 额外订阅1h没有对应的env，无需处理
		return nil, nil
	}
	if t.runtime.outsideMarkets(exs) &&
		(env.Exchange != exs.Scope || env.MarketType != "") {
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "reference environment %s_%s belongs to another market", exs.Symbol, evt.TimeFrame)
	}
	if t.liveMode() {
		if env.TimeStop > evt.TimeMS {
			// This bar has expired, ignore it, the crawler may push the processed expired bar when starting
			return nil, nil
		} else if env.TimeStop > 0 && env.TimeStop < evt.TimeMS {
			lackNum := int(math.Round(float64(evt.TimeMS-env.TimeStop) / float64(env.TFMSecs)))
			if lackNum > 0 {
				t.Logger().Warn("taEnv bar lack", zap.Int("num", lackNum), zap.String("env", exs.Symbol+"_"+evt.TimeFrame))
			}
		}
	}
	openVal, err := evt.OpenValue()
	if err != nil {
		return nil, errs.New(core.ErrInvalidBars, err)
	}
	highVal, err := evt.HighValue()
	if err != nil {
		return nil, errs.New(core.ErrInvalidBars, err)
	}
	lowVal, err := evt.LowValue()
	if err != nil {
		return nil, errs.New(core.ErrInvalidBars, err)
	}
	closeVal, err := evt.CloseValue()
	if err != nil {
		return nil, errs.New(core.ErrInvalidBars, err)
	}
	volumeVal, err := evt.VolumeValue()
	if err != nil {
		return nil, errs.New(core.ErrInvalidBars, err)
	}
	err = env.OnBar(evt.TimeMS, openVal, highVal, lowVal, closeVal, volumeVal, evt.QuoteValue(), evt.BuyVolumeValue(), evt.TradeNumValue())
	if err != nil {
		return nil, errs.New(errs.CodeRunTime, err)
	}
	return env, nil
}

func (t *Trader) FeedDataSeries(evt *orm.DataSeries) *errs.Error {
	if evt == nil {
		return nil
	}
	h, err := t.lockDerived()
	if err != nil {
		return err
	}
	if h != nil {
		defer h.mu.Unlock()
	}
	err = t.dispatchDataSeries(evt)
	if err == nil && h != nil {
		t.feedDerived(h, evt)
	}
	return err
}

func (t *Trader) loadDerivedHub() unsafe.Pointer { return atomic.LoadPointer(&t.derived) }

func (t *Trader) installDerivedHub(h unsafe.Pointer) bool {
	return atomic.CompareAndSwapPointer(&t.derived, nil, h)
}

func (t *Trader) dispatchDataSeries(evt *orm.DataSeries) *errs.Error {
	var exs *orm.Instrument
	var errSymbol *errs.Error
	exs, errSymbol = t.ResolveDataSeriesSymbol(evt)
	if errSymbol != nil {
		return errSymbol
	}
	if exs == nil && orm.NormalizeSeriesSource(evt.Source) == orm.SeriesSourceKline {
		return errs.NewMsg(core.ErrInvalidSymbol, "series sid %d not found", evt.Sid)
	}
	if exs == nil {
		return invalidRuntimeSeriesSymbol(evt)
	}
	if orm.NormalizeSeriesSource(evt.Source) != orm.SeriesSourceKline || !evt.HasOHLCV() {
		return t.feedDataOnlySeries(evt, exs)
	}
	if t.runtime.outsideMarkets(exs) {
		return t.feedReferenceKline(evt)
	}
	return t.feedClosedSeries(evt, exs)
}

func (t *Trader) feedReferenceKline(evt *orm.DataSeries) *errs.Error {
	env, err := t.OnEnvSeries(evt)
	if err != nil || env == nil {
		return err
	}
	subKey := series.DataSubKey(evt.Source, evt.Sid, evt.TimeFrame)
	runs := t.accountRuns().runs
	for i := range runs {
		run := &runs[i]
		if !run.trades() {
			continue
		}
		infoJobs := t.strategyState().InfoJobMapView(run.name)[subKey]
		if err := t.onAccountInfoSeries(run.key, env, evt, infoJobs, nil); err != nil {
			return err
		}
	}
	return nil
}

func (t *Trader) feedDataOnlySeries(evt *orm.DataSeries, resolved ...*orm.Instrument) *errs.Error {
	if evt == nil {
		return nil
	}
	strategyState := t.strategyState()
	if strategyState == nil {
		return errs.NewMsg(core.ErrRunTime, "runtime strategy state is required for data series")
	}
	var exs *orm.Instrument
	if len(resolved) > 0 {
		exs = resolved[0]
	} else {
		var err *errs.Error
		exs, err = t.ResolveDataSeriesSymbol(evt)
		if err != nil {
			return err
		}
	}
	subKey := series.DataSubKey(evt.Source, evt.Sid, evt.TimeFrame)
	runs := t.accountRuns()
	if !evt.IsWarmUp && orm.NormalizeSeriesSource(evt.Source) == orm.SeriesSourceFundingRate {
		sid := evt.Sid
		if exs != nil {
			sid = exs.ID
		}
		if sid != 0 {
			for _, m := range runs.managers {
				if recorder, ok := m.mgr.(interface{ RecordFundingSeries(int32, *orm.DataSeries) }); ok {
					recorder.RecordFundingSeries(sid, evt)
				}
			}
		}
	}
	dispatched := false
	for i := range runs.runs {
		run := &runs.runs[i]
		if !run.trades() {
			continue
		}
		dispatched = true
		jobMap := strategyState.InfoJobMapView(run.name)[subKey]
		deliverDataOnlySeries(jobMap, evt, exs, t.runtime)
	}
	if !dispatched {
		jobMap := strategyState.InfoJobMapView(t.runtime.DefaultAccount)[subKey]
		deliverDataOnlySeries(jobMap, evt, exs, t.runtime)
	}
	return nil
}

func deliverDataOnlySeries(jobMap map[strat.JobKey]*strat.StratJob, evt *orm.DataSeries, exs *orm.Instrument, deps *RuntimeDeps) {
	for job := range executionInfoJobs(jobMap, deps) {
		deliverDataOnlyJob(job, evt, exs, strat.DataRoleCustom)
	}
}

func deliverDataOnlyJob(job *strat.StratJob, evt *orm.DataSeries, exs *orm.Instrument, role strat.DataRole) *strat.DataFields {
	if job.Strat.OnData == nil {
		return nil
	}
	fields := job.SetData(evt)
	job.SetWarmUp(evt.IsWarmUp)
	num1, num2 := strat.GetJobInOutNum(job)
	job.Strat.OnData(job, strat.DataEvent{DataFields: fields, Role: role, Symbol: exs})
	strat.CheckJobInOutNum(job, "OnData", num1, num2)
	return fields
}

// feedClosedSeries feeds one closed OHLCV bar through the stages of a bar: guards, price registration, contract
// rolls, order matching, equity observation, then strategy dispatch. Every stage works on the same immutable
// account-run snapshot, so the accounts cannot change under a bar.
func (t *Trader) feedClosedSeries(evt *orm.DataSeries, resolved ...*orm.Instrument) *errs.Error {
	var exs *orm.Instrument
	if len(resolved) > 0 {
		exs = resolved[0]
	} else {
		var err *errs.Error
		exs, err = t.ResolveDataSeriesSymbol(evt)
		if err != nil {
			return err
		}
	}
	if exs == nil {
		return errs.NewMsg(core.ErrInvalidSymbol, "series sid %d not found", evt.Sid)
	}
	closeVal, closeErr := evt.CloseValue()
	if closeErr != nil {
		return errs.New(core.ErrInvalidBars, closeErr)
	}
	if !evt.IsWarmUp {
		if err := t.preBar(evt, exs); err != nil {
			return err
		}
	}
	runs := t.accountRuns()
	odMatch := t.coreState().OrderMatchEnabled(evt.TimeFrame)
	// Orders live on actual contracts at raw prices: a bar of a continuous series is matched, marked and priced
	// as the raw bar of the contract in effect (mevt); the strategy sees evt.
	mevt := t.contractBar(evt, exs)
	t.registerBarPrices(evt, mevt, exs, closeVal)
	if !evt.IsWarmUp {
		t.rollStage(runs, evt, mevt, exs)
	}
	if !odMatch && !evt.IsWarmUp && t.backtestMode() && t.hasCoarseFallbackOrders(runs, mevt.Sid, mevt) {
		odMatch = true
	}
	var ordersBuf [4][]*ormo.InOutOrder
	accOrders := newAccountOrders(len(runs.runs), &ordersBuf)
	if odMatch && !evt.IsWarmUp {
		if err := t.matchStage(runs, mevt, accOrders); err != nil {
			return err
		}
	}
	if !evt.IsWarmUp {
		t.observeAccountsEquity(runs, odMatch, accOrders)
	}
	env, errEnv := t.OnEnvSeries(evt)
	if errEnv != nil {
		t.Logger().Error(fmt.Sprintf("%s/%s OnEnvSeries fail", exs.Symbol, evt.TimeFrame), zap.Error(errEnv))
		return errEnv
	} else if env == nil {
		return nil
	}
	barExpired := t.barExpired(evt, exs)
	if t.parallelOnBar() && !orderedBacktestFor(t.runtime) {
		return t.feedClosedSeriesParallel(runs, evt, env, exs, odMatch, accOrders, barExpired)
	}
	return t.feedClosedSeriesSerial(runs, evt, env, exs, odMatch, accOrders, barExpired)
}

// preBar runs the guards that must see the bar before its price is registered: the backtest data-gap guard
// (bt_gap_bars) and the in-run delist sweep.
func (t *Trader) preBar(evt *orm.DataSeries, exs *orm.Instrument) *errs.Error {
	if genv, ok := t.strategyEnv(strat.Key(exs, evt.TimeFrame)); ok && genv != nil {
		nextOpen, _ := evt.FloatValue("open")
		if gerr := t.guardBarGap(exs.Calendar(), evt.TimeMS, evt.TimeFrame, exs.Symbol, genv.TimeStop, genv.TFMSecs, nextOpen); gerr != nil {
			return gerr
		}
	}
	return t.sweepDelistedAll(evt.TimeMS)
}

// registerBarPrices records the bar's close as the current price of its instrument, and of the contract in effect
// when the bar belongs to a continuous series.
func (t *Trader) registerBarPrices(evt, mevt *orm.DataSeries, exs *orm.Instrument, closeVal float64) {
	if !evt.IsWarmUp && mevt != evt {
		t.strategyState().NoteContractBar(mevt)
	}
	market := t.marketState()
	if market == nil || market.Prices == nil {
		return
	}
	market.Prices.SetBarPriceAt(t.TimeMS(), exs, closeVal)
	if mevt != evt && !evt.IsWarmUp {
		if raw, rawErr := mevt.CloseValue(); rawErr == nil {
			market.Prices.SetBarPriceAt(t.TimeMS(), mevt.Ins, raw)
		}
	}
}

// rollStage handles contract rolls and expiry for a live bar, and tells every simulated manager that the series
// was observed.
func (t *Trader) rollStage(runs *accountRunSet, evt, mevt *orm.DataSeries, exs *orm.Instrument) {
	if !t.backtestMode() && exs.Combined && t.strategyState().FirstRollCheck(exs.ID) {
		reconcileRolls(t.strategyState(), t.orderManager, exs.ID, t.Logger())
	}
	if mevt != evt {
		// the old leg of a roll is matched on the old contract's raw bar of this bar before the new leg is placed
		for _, m := range runs.managers {
			if book := rollBookOf(m.mgr); book != nil {
				book.step(evt)
			}
		}
		placeRollEntries(t.strategyState(), t.orderManager, exs.ID, t.Logger())
	}
	t.expiryGuard(runs, mevt)
	t.recordAccountSeriesObserved(runs, mevt.Sid, mevt)
}

// matchStage matches every account's open orders against the bar and keeps what is still open in accOrders. A
// simulated account's ledger follows the clock also while it holds no order: trading-day rolls, T+N cash
// settlement, dividend payments and the instrument's mark.
func (t *Trader) matchStage(runs *accountRunSet, mevt *orm.DataSeries, accOrders accountOrders) *errs.Error {
	for i := range runs.runs {
		run := &runs.runs[i]
		if !run.trades() {
			continue
		}
		allOrders := t.openOrdersOf(run)
		if len(allOrders) > 0 {
			if run.mgr == nil {
				return errs.NewMsg(core.ErrRunTime, "order manager is not available for account %s", run.key)
			}
			if updateErr := run.mgr.UpdateByDataSeries(allOrders, mevt); updateErr != nil {
				return updateErr
			}
			accOrders[i] = stillOpen(allOrders)
		} else if run.local != nil {
			if updateErr := run.local.UpdateByDataSeries(nil, mevt); updateErr != nil {
				return updateErr
			}
		}
	}
	return nil
}

// openOrdersOf returns the account's open orders in execution order (a snapshot or the manager's cache).
func (t *Trader) openOrdersOf(run *accountRun) []*ormo.InOutOrder {
	run.openLock.Lock()
	orders := t.closedBarOpenOrders(run.openOds, run.mgr)
	run.openLock.Unlock()
	return orders
}

// barExpired reports whether a live bar arrived too late to open orders on: it is measured from the bar's own end
// (a session-grid bar is not TimeMS + timeframe long). Outside live trading a bar never expires.
func (t *Trader) barExpired(evt *orm.DataSeries, exs *orm.Instrument) bool {
	tfSecs := utils2.TFToSecs(evt.TimeFrame)
	delaySecs := int((t.TimeMS()-evt.TimeMS)/1000) - tfSecs
	if sessionCalendar(evt.Ins) != nil {
		delaySecs = int((t.TimeMS() - seriesEndMSForMatch(evt)) / 1000)
	}
	if delaySecs < max(60, tfSecs/2) {
		return false
	}
	if t.liveMode() && !evt.IsWarmUp {
		t.Logger().Warn(fmt.Sprintf("%s/%s delay %v s, open order disabled for this data series", exs.Symbol, evt.TimeFrame, delaySecs))
		return true
	}
	return false
}

// accountOrders holds the still-open orders of each account run for the bar being fed, indexed like the run set.
// A runtime has a handful of accounts, so it is backed by the caller's stack array.
type accountOrders [][]*ormo.InOutOrder

func newAccountOrders(n int, buf *[4][]*ormo.InOutOrder) accountOrders {
	if n <= len(buf) {
		return buf[:n]
	}
	return make(accountOrders, n)
}

// stillOpen returns orders without the finished ones; when none finished, orders itself (read-only snapshot).
func stillOpen(orders []*ormo.InOutOrder) []*ormo.InOutOrder {
	for i, od := range orders {
		if od.Status < ormo.InOutStatusFullExit {
			continue
		}
		open := make([]*ormo.InOutOrder, i, len(orders))
		copy(open, orders[:i])
		for _, od := range orders[i+1:] {
			if od.Status < ormo.InOutStatusFullExit {
				open = append(open, od)
			}
		}
		return open
	}
	return orders
}

// contractBar returns the bar the order managers see for a bar of the series of exs: the bar itself, or for a
// continuous series (Instrument.Combined) the raw bar of the contract in effect (Sid and Ins of the contract,
// prices and volumes unadjusted, no segment). The bar also tells the strategy state which contract the series
// trades from. A continuous series without a known contract yields the bar itself.
func (t *Trader) contractBar(evt *orm.DataSeries, exs *orm.Instrument) *orm.DataSeries {
	if exs == nil || !exs.Combined {
		return evt
	}
	state := t.strategyState()
	if state == nil {
		return evt
	}
	state.NoteBar(evt)
	// the contract the bar itself was read from; the one in effect for a bar that carries no segment
	var contract *orm.Instrument
	if evt.Adj != nil {
		contract = evt.Adj.Instrument
	}
	if contract == nil {
		contract = state.MappedOf(exs.ID)
	}
	if contract == nil {
		return evt
	}
	out := *evt
	price, volume := 1/evt.AdjFactor(), 1.0
	if evt.Adj != nil && evt.Adj.VolFactor > 0 {
		volume = 1 / evt.Adj.VolFactor
	}
	if price != 1 || volume != 1 {
		raw := orm.RescaleSeries(evt, price, volume)
		out = *raw
		out.Values = make(map[string]any, len(raw.Values))
		for k, v := range raw.Values {
			if k != orm.FieldFactor {
				out.Values[k] = v
			}
		}
	}
	out.Sid, out.Ins, out.Adj = contract.ID, contract, nil
	return &out
}

// accountOrderLog counts, for the live "OnSeries" log line, the orders of the bar's series next to all open
// orders of an account.
func accountOrderLog(account string, orders []*ormo.InOutOrder, exs *orm.Instrument, tf string) string {
	curNum := 0
	for _, od := range orders {
		if od.Status < ormo.InOutStatusFullExit && int32(od.Sid) == exs.ID && od.Timeframe == tf {
			curNum++
		}
	}
	return fmt.Sprintf("%s: %d/%d", account, curNum, len(orders))
}

// accountBarOrders returns the open orders account run sees on this bar: the matching stage's remainder, or a
// fresh snapshot when matching was off.
func (t *Trader) accountBarOrders(run *accountRun, idx int, odMatch bool, accOrders accountOrders) []*ormo.InOutOrder {
	if odMatch {
		return accOrders[idx]
	}
	return t.openOrdersOf(run)
}

func (t *Trader) feedClosedSeriesSerial(runs *accountRunSet, evt *orm.DataSeries, env *ta.BarEnv, exs *orm.Instrument,
	odMatch bool, accOrders accountOrders, barExpired bool) *errs.Error {
	var runErr *errs.Error
	var accOdArr []string
	liveLog := t.liveMode() && !evt.IsWarmUp // the per-series order count only feeds this log line
	if t.liveMode() {
		accOdArr = make([]string, 0, len(runs.runs))
	}
	for i := range runs.runs {
		run := &runs.runs[i]
		if !run.trades() {
			continue
		}
		allOrders := t.accountBarOrders(run, i, odMatch, accOrders)
		if liveLog {
			accOdArr = append(accOdArr, accountOrderLog(run.key, allOrders, exs, evt.TimeFrame))
		}
		if curErr := t.onAccountDataSeries(run, env, evt, allOrders, barExpired); curErr != nil {
			if runErr != nil {
				t.Logger().Error("onAccountDataSeries fail", zap.String("account", run.key), zap.Error(curErr))
			} else {
				runErr = curErr
			}
		}
	}
	if t.liveMode() && len(accOdArr) > 0 {
		t.Logger().Info("OnSeries", zap.String("pair", exs.Symbol), zap.String("tf", evt.TimeFrame),
			zap.Strings("accOdNums", accOdArr))
	}
	return runErr
}

func (t *Trader) backtestMode() bool {
	if state := t.coreState(); state != nil {
		return state.BackTestMode
	}
	return false
}

func (t *Trader) recordAccountSeriesObserved(runs *accountRunSet, sid int32, evt *orm.DataSeries) {
	if evt == nil || sid == 0 || evt.TimeFrame == "" {
		return
	}
	endMS := seriesEndMSForMatch(evt)
	for i := range runs.runs {
		run := &runs.runs[i]
		if run.trades() && run.local != nil {
			run.local.recordSeriesObserved(sid, evt.TimeFrame, endMS)
		}
	}
}

func (t *Trader) hasCoarseFallbackOrders(runs *accountRunSet, sid int32, evt *orm.DataSeries) bool {
	if evt == nil || sid == 0 || evt.TimeFrame == "" {
		return false
	}
	for i := range runs.runs {
		run := &runs.runs[i]
		if !run.trades() || run.local == nil {
			continue
		}
		run.openLock.Lock()
		matched := false
		for _, od := range run.openOds {
			if od != nil && od.Status < ormo.InOutStatusFullExit && int32(od.Sid) == sid &&
				od.Timeframe == evt.TimeFrame && run.local.effectiveMatchTimeFrame(od, evt) == evt.TimeFrame {
				matched = true
				break
			}
		}
		run.openLock.Unlock()
		if matched {
			return true
		}
	}
	return false
}

func (t *Trader) feedClosedSeriesParallel(runs *accountRunSet, evt *orm.DataSeries, env *ta.BarEnv, exs *orm.Instrument,
	odMatch bool, accOrders accountOrders, barExpired bool) *errs.Error {
	var accOdArr []string
	liveLog := t.liveMode() && !evt.IsWarmUp
	if t.liveMode() {
		accOdArr = make([]string, 0, len(runs.runs))
	}
	errCh := make(chan parallelError, len(runs.runs))
	var wg sync.WaitGroup
	for i := range runs.runs {
		run := &runs.runs[i]
		if !run.trades() {
			continue
		}
		allOrders := t.accountBarOrders(run, i, odMatch, accOrders)
		if liveLog {
			accOdArr = append(accOdArr, accountOrderLog(run.key, allOrders, exs, evt.TimeFrame))
		}
		wg.Add(1)
		go func(run *accountRun, ods []*ormo.InOutOrder) {
			defer wg.Done()
			if err := t.onAccountDataSeries(run, env, evt, ods, barExpired); err != nil {
				errCh <- parallelError{key: run.key, err: err}
			}
		}(run, allOrders)
	}
	wg.Wait()
	close(errCh)
	if err := selectParallelError(errCh); err != nil {
		return err
	}
	if t.liveMode() && len(accOdArr) > 0 {
		t.Logger().Info("OnSeries", zap.String("pair", exs.Symbol), zap.String("tf", evt.TimeFrame),
			zap.Strings("accOdNums", accOdArr))
	}
	return nil
}

func (t *Trader) onAccountDataSeries(run *accountRun, env *ta.BarEnv, evt *orm.DataSeries, curOrders []*ormo.InOutOrder, barExpired bool) *errs.Error {
	if t.parallelOnBar() && !orderedBacktestFor(t.runtime) {
		return t.onAccountDataSeriesParallel(run, env, evt, curOrders, barExpired)
	}
	return t.onAccountDataSeriesSerial(run, env, evt, curOrders, barExpired)
}

func (t *Trader) onAccountDataSeriesSerial(run *accountRun, env *ta.BarEnv, evt *orm.DataSeries,
	curOrders []*ormo.InOutOrder, barExpired bool) *errs.Error {
	envKey := strat.EnvKey{Sid: evt.Sid, TF: evt.TimeFrame}
	var jobs map[string]*strat.StratJob
	var infoJobMap map[string]map[strat.JobKey]*strat.StratJob
	strategyState := t.strategyState()
	if strategyState == nil {
		return errs.NewMsg(core.ErrRunTime, "runtime strategy state is required for data series")
	}
	accountName := run.name
	jobs = strategyState.JobMapView(accountName, envKey)
	infoJobMap = strategyState.InfoJobMapView(accountName)
	var infoJobs map[strat.JobKey]*strat.StratJob
	if len(infoJobMap) > 0 {
		infoJobs = infoJobMap[series.DataSubKey(evt.Source, evt.Sid, evt.TimeFrame)]
	}
	if len(jobs) == 0 && len(infoJobs) == 0 {
		return nil
	}
	odMgr := run.mgr
	isWarmup := evt.IsWarmUp
	var handledJobs map[*strat.StratJob]bool
	if len(infoJobs) > 0 {
		handledJobs = make(map[*strat.StratJob]bool, len(jobs))
	}
	for job := range executionStratJobs(jobs, t.runtime) {
		if handledJobs != nil {
			handledJobs[job] = true
		}
		var fields *strat.DataFields
		if job.Strat.OnData != nil {
			fields = job.SetData(evt)
		}
		job.SetWarmUp(isWarmup)
		job.InitBar(curOrders)
		if err := t.onAccountDataSeriesJob(odMgr, job, evt, fields, barExpired); err != nil {
			return err
		}
	}
	return t.onAccountInfoSeries(run.key, env, evt, infoJobs, handledJobs)
}

func (t *Trader) onAccountInfoSeries(account string, env *ta.BarEnv, evt *orm.DataSeries,
	infoJobs map[strat.JobKey]*strat.StratJob, handledJobs map[*strat.StratJob]bool) *errs.Error {
	symbol := t.seriesSymbol(evt)
	isWarmup := evt.IsWarmUp
	key := series.DataSubKey(evt.Source, evt.Sid, evt.TimeFrame)
	for job := range executionInfoJobs(infoJobs, t.runtime) {
		t.bindJobRuntime(job)
		if handledJobs[job] || job.HiddenDataSub(key) {
			continue
		}
		fields := job.SetData(evt)
		job.SetWarmUp(isWarmup)
		num1, num2 := strat.GetJobInOutNum(job)
		if job.Strat.OnData != nil {
			job.Strat.OnData(job, strat.DataEvent{
				DataFields: fields,
				Role:       strat.DataRoleInfo,
				Symbol:     evt.Ins,
			})
			strat.CheckJobInOutNum(job, "OnData", num1, num2)
		} else if job.Strat.OnInfoBar != nil {
			job.Strat.OnInfoBar(job, env, symbol, evt.TimeFrame)
			strat.CheckJobInOutNum(job, "OnInfoBar", num1, num2)
		}
		if job.Strat.BatchInfo && job.Strat.OnBatchInfos != nil {
			AddBatchJobWithRuntimeDeps(t.runtime, t.BatchState(), account, evt.TimeFrame, job, env)
		}
	}
	if env.VNum > 1000 && !isWarmup {
		keyAt := "first_hit_at"
		keyNum := "first_hit_vnum"
		if cacheVal, ok := env.Data.Load(keyAt); ok {
			firstAt, _ := cacheVal.(int)
			firstNumVal, _ := env.Data.Load(keyNum)
			firstNum, _ := firstNumVal.(int)
			if env.BarNum-firstAt > 10 {
				if env.VNum-firstNum > 0 {
					addNum := env.VNum - firstNum
					addFor := env.BarNum - firstAt
					errMsg := "series too many (total %v), new add %v in %v bars, try replace `NewSeries` with `Series.To`"
					t.setBotRunning(false)
					return errs.NewMsg(errs.CodeRunTime, errMsg, env.VNum, addNum, addFor)
				}
			}
		} else {
			env.Data.Store(keyAt, env.BarNum)
			env.Data.Store(keyNum, env.VNum)
		}
	}
	return nil
}

func (t *Trader) onAccountDataSeriesParallel(run *accountRun, env *ta.BarEnv, evt *orm.DataSeries, curOrders []*ormo.InOutOrder, barExpired bool) *errs.Error {
	symbol := t.seriesSymbol(evt)
	envKey := strat.EnvKey{Sid: evt.Sid, TF: evt.TimeFrame}
	var jobs map[string]*strat.StratJob
	var infoJobMap map[string]map[strat.JobKey]*strat.StratJob
	strategyState := t.strategyState()
	if strategyState == nil {
		return errs.NewMsg(core.ErrRunTime, "runtime strategy state is required for data series")
	}
	accountName := run.name
	jobs = strategyState.JobMapView(accountName, envKey)
	infoJobMap = strategyState.InfoJobMapView(accountName)
	var infoJobs map[strat.JobKey]*strat.StratJob
	var subKey string
	if len(infoJobMap) > 0 {
		subKey = series.DataSubKey(evt.Source, evt.Sid, evt.TimeFrame)
		infoJobs = infoJobMap[subKey]
	}
	if len(jobs) == 0 && len(infoJobs) == 0 {
		return nil
	}
	odMgr := run.mgr
	isWarmup := evt.IsWarmUp
	var wg sync.WaitGroup
	parallelOnBar := t.parallelOnBar() && !orderedBacktestFor(t.runtime)
	jobKeys := make([]string, 0, len(jobs))
	for key := range jobs {
		jobKeys = append(jobKeys, key)
	}
	if orderedBacktestFor(t.runtime) {
		sort.Strings(jobKeys)
	}
	var errCh chan parallelError
	if parallelOnBar {
		errCh = make(chan parallelError, len(jobKeys))
	}
	var handledJobs map[*strat.StratJob]bool
	if len(infoJobs) > 0 {
		handledJobs = make(map[*strat.StratJob]bool, len(jobs))
	}
	for _, jobKey := range jobKeys {
		job := jobs[jobKey]
		if handledJobs != nil {
			handledJobs[job] = true
		}
		var fields *strat.DataFields
		if job.Strat.OnData != nil {
			fields = job.SetData(evt)
		}
		job.SetWarmUp(isWarmup)
		job.InitBar(curOrders)
		if !parallelOnBar {
			if err := t.onAccountDataSeriesJob(odMgr, job, evt, fields, barExpired); err != nil {
				return err
			}
		} else {
			wg.Add(1)
			go func(key string, j *strat.StratJob, data *strat.DataFields) {
				defer wg.Done()
				if errCur := t.onAccountDataSeriesJob(odMgr, j, evt, data, barExpired); errCur != nil {
					errCh <- parallelError{key: key, err: errCur}
				}
			}(jobKey, job, fields)
		}
	}
	if parallelOnBar {
		wg.Wait()
		close(errCh)
		if err := selectParallelError(errCh); err != nil {
			return err
		}
	}
	for job := range executionInfoJobs(infoJobs, t.runtime) {
		if handledJobs[job] || job.HiddenDataSub(subKey) {
			continue
		}
		t.bindJobRuntime(job)
		fields := job.SetData(evt)
		job.SetWarmUp(isWarmup)
		num1, num2 := strat.GetJobInOutNum(job)
		if job.Strat.OnData != nil {
			job.Strat.OnData(job, strat.DataEvent{
				DataFields: fields,
				Role:       strat.DataRoleInfo,
				Symbol:     evt.Ins,
			})
			strat.CheckJobInOutNum(job, "OnData", num1, num2)
		} else if job.Strat.OnInfoBar != nil {
			job.Strat.OnInfoBar(job, env, symbol, evt.TimeFrame)
			strat.CheckJobInOutNum(job, "OnInfoBar", num1, num2)
		}
		if job.Strat.BatchInfo && job.Strat.OnBatchInfos != nil {
			AddBatchJobWithRuntimeDeps(t.runtime, t.BatchState(), run.key, evt.TimeFrame, job, env)
		}
	}
	if env.VNum > 1000 && !isWarmup {
		keyAt := "first_hit_at"
		keyNum := "first_hit_vnum"
		if cacheVal, ok := env.Data.Load(keyAt); ok {
			firstAt, _ := cacheVal.(int)
			firstNumVal, _ := env.Data.Load(keyNum)
			firstNum, _ := firstNumVal.(int)
			if env.BarNum-firstAt > 10 {
				if env.VNum-firstNum > 0 {
					addNum := env.VNum - firstNum
					addFor := env.BarNum - firstAt
					errMsg := "series too many (total %v), new add %v in %v bars, try replace `NewSeries` with `Series.To`"
					t.setBotRunning(false)
					return errs.NewMsg(errs.CodeRunTime, errMsg, env.VNum, addNum, addFor)
				}
			}
		} else {
			env.Data.Store(keyAt, env.BarNum)
			env.Data.Store(keyNum, env.VNum)
		}
	}
	return nil
}

func (t *Trader) onAccountDataSeriesJob(odMgr IOrderMgr, job *strat.StratJob, evt *orm.DataSeries, fields *strat.DataFields, barExpired bool) *errs.Error {
	t.bindJobRuntime(job)
	account := job.Account
	job.BeforeBar(evt) // day roll, session open, suspension, queued rejections (OnEvent); warm-up bars only advance the tracker
	if job.Strat.OnData != nil {
		job.Strat.OnData(job, strat.DataEvent{
			DataFields: fields,
			Role:       strat.DataRoleMain,
			Symbol:     job.Ins,
		})
	} else if job.Strat.OnBar != nil {
		job.Strat.OnBar(job)
	}
	job.AfterBar(evt) // session close
	isWarmup := job.IsWarmUpState()
	isBatch := job.Strat.BatchInOut && job.Strat.OnBatchJobs != nil
	if !barExpired {
		if isBatch {
			AddBatchJobWithRuntimeDeps(t.runtime, t.BatchState(), account, evt.TimeFrame, job, nil)
		}
	} else {
		entryNum := job.PendingEntryCount()
		if t.liveMode() && !isWarmup && entryNum > 0 {
			t.Logger().Info("skip open orders by bar expired", zap.String("acc", account),
				zap.String("pair", t.seriesSymbol(evt)), zap.String("tf", evt.TimeFrame),
				zap.Int("num", entryNum))
			if strategyState := t.strategyState(); strategyState != nil {
				strategyState.AddAccFailOpens(account, strat.FailOpenBarTooLate, entryNum)
			}
			_ = job.DropEntryRequests()
		}
	}
	if !isWarmup {
		err := strat.CheckCustomExits(job)
		if err != nil {
			return err
		}
		if odMgr == nil {
			return errs.NewMsg(core.ErrRunTime, "order manager is not available for account %s", account)
		}
		_, _, err = odMgr.ProcessOrders(job)
		if err != nil {
			return err
		}
	}
	return nil
}

func (t *Trader) OnEnvEnd(evt *orm.DataSeries) {
	var envKey strat.EnvKey
	if evt != nil {
		exs, err := t.ResolveDataSeriesSymbol(evt)
		if err != nil {
			t.Logger().Warn("resolve series symbol on env end fail", zap.Int32("sid", evt.Sid), zap.Error(err))
			return
		}
		if exs == nil {
			t.Logger().Warn("series symbol missing on env end", zap.Int32("sid", evt.Sid))
			return
		}
		envKey = strat.Key(exs, evt.TimeFrame)
		if t.runtime.outsideMarkets(exs) {
			if env, ok := t.strategyEnv(envKey); ok &&
				env.Exchange == exs.Scope && env.MarketType == "" {
				env.Reset()
			}
			return
		}
	}
	for _, m := range t.accountRuns().managers {
		if err := m.mgr.OnEnvEnd(evt); err != nil {
			t.Logger().Warn("close orders on env end fail", zap.String("acc", m.name), zap.Error(err))
		}
	}
	if evt == nil {
		return
	}
	env, ok := t.strategyEnv(envKey)
	if ok {
		env.Reset()
	}
}

// expiryGuard is the expiry safety net: a position still open in a dated future when at most GuardDays trading
// days (config.RollConfig.Guard, default 1) remain before its expiry is closed at the market with
// core.ExitTagExpiryGuard, so it never runs into physical delivery. bar is the bar of the contract. A continuous
// instrument under auto policy is normally rolled earlier by the roll table (its expiry rule); this net catches
// contracts the strategy trades directly, policies that do not roll, and a missing roll table. Cash-settled
// contracts that reach expiry open are still settled by the ledger's Expiry event, the last resort.
func (t *Trader) expiryGuard(runs *accountRunSet, bar *orm.DataSeries) {
	ins := bar.Ins
	if ins == nil || ins.Kind != orm.KindFuture || ins.Combined || ins.Expiry <= 0 {
		return
	}
	state := t.strategyState()
	guard := config.DefaultGuardDays
	if state != nil {
		if rc := state.RollConfigOf(ins); rc != nil {
			guard = rc.Guard()
		}
	}
	if guard <= 0 {
		return
	}
	if tradingDaysLeft(ins, seriesEndMSForMatch(bar)) > guard {
		return
	}
	for _, m := range runs.managers {
		mgr := m.mgr
		if mgr == nil {
			continue
		}
		openOds, lock := t.openOrders(m.name)
		lock.Lock()
		var hold []*ormo.InOutOrder
		for _, od := range openOds {
			if od != nil && od.Status < ormo.InOutStatusFullExit && od.Sid == int64(ins.ID) {
				hold = append(hold, od)
			}
		}
		lock.Unlock()
		if len(hold) == 0 {
			continue
		}
		if err := mgr.ExitAndFill(hold, &strat.ExitReq{Tag: core.ExitTagExpiryGuard, Force: true}); err != nil {
			t.Logger().Error("expiry guard exit failed", zap.String("pair", ins.Symbol), zap.Error(err))
		}
	}
}

// tradingDaysLeft counts the trading days after nowMS up to and including the expiry day of ins. A calendar
// without listed days (around the clock) counts calendar days.
func tradingDaysLeft(ins *orm.Instrument, nowMS int64) int {
	cal := ins.Calendar()
	if cal.Is24x7() {
		left := (ins.Expiry - nowMS + 86400000 - 1) / 86400000
		return int(max(left, 0))
	}
	day, ok := cal.TradingDay(nowMS - 1)
	if !ok {
		return 1 << 30
	}
	expDay, ok := cal.TradingDay(ins.Expiry - 1)
	if !ok {
		expDay, ok = cal.TradingDay(ins.Expiry)
		if !ok {
			return 1 << 30
		}
	}
	n := 0
	for _, d := range cal.Days(day, expDay) {
		if d.Date > day {
			n++
		}
	}
	return n
}
