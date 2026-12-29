package trader

import (
	"fmt"
	"path/filepath"
	"sync/atomic"
	"unsafe"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	orderspkg "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/biz/rolls"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"

	ta "github.com/banbox/banta"
	"github.com/sasha-s/go-deadlock"
	"go.uber.org/zap"
)

type Trader struct {
	// Keep Trader copyable: callers pass it by value. The pointer is accessed
	// atomically so a zero-value Trader can still lazily initialize its queue.
	batchState unsafe.Pointer
	derived    unsafe.Pointer
	runtime    *biz.RuntimeDeps
	// bar is the run-mode policy of the bar pipeline, chosen once in NewTrader (see BarPolicy).
	bar BarPolicy
}

// NewTrader binds a complete runtime to a Trader. Runtime
// roots own construction; this function never supplies missing state.
func NewTrader(deps *biz.RuntimeDeps) (Trader, *errs.Error) {
	if err := biz.ValidateTraderRuntimeDeps(deps); err != nil {
		return Trader{}, err
	}
	if !deps.Orders.RuntimeBindingsMatch(deps.Core, deps.Clock, deps.Market.Prices, nil, deps.ConfigView()) {
		return Trader{}, errs.NewMsg(core.ErrBadConfig, "order state is not bound to this runtime")
	}
	if !deps.Strategies.RuntimeBindingsMatch(deps.Env, deps.Accounts, deps.Orders) {
		return Trader{}, errs.NewMsg(core.ErrBadConfig, "strategy state is not bound to this runtime")
	}
	if !deps.Strategies.OrderProcessorBindingsMatch(deps.Trading, deps.DefaultAccount) {
		return Trader{}, errs.NewMsg(core.ErrBadConfig, "strategy order processor is not bound to this runtime")
	}
	return Trader{batchState: unsafe.Pointer(deps.Batch), runtime: deps, bar: policyFor(deps)}, nil
}

// BindRuntimeDeps is the one-time composition-root binding step for the
// strategy and order states. Trader deliberately only verifies this binding;
// moving the mutation here keeps a partially assembled dependency value from
// being completed invisibly by a downstream consumer.
func BindRuntimeDeps(deps *biz.RuntimeDeps) *errs.Error {
	if err := biz.ValidateRuntimeStateBindings(deps); err != nil {
		return err
	}
	// the cold-path composition step is transactional across the separately owned strategy and order states
	defer deps.Strategies.LockBindTx()()
	if deps.Strategies.RuntimeBindingsMatch(deps.Env, deps.Accounts, deps.Orders) &&
		deps.Orders.RuntimeBindingsMatch(deps.Core, deps.Clock, deps.Market.Prices, nil, deps.ConfigView()) {
		return bindRuntimeOrderProcessor(deps)
	}
	if !deps.Strategies.CanBindRuntime(deps.Env, deps.Accounts, deps.Orders) {
		return errs.NewMsg(core.ErrBadConfig, "strategy state is already bound to another runtime")
	}
	if !deps.Orders.CanBindRuntime(deps.Core, deps.Clock, deps.Market.Prices, nil, deps.ConfigView()) {
		return errs.NewMsg(core.ErrBadConfig, "order state is already bound to another runtime")
	}
	if !deps.Strategies.BindRuntimeOnce(deps.Env, deps.Accounts, deps.Orders) {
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
		if deps.Config.DataDir() != "" {
			deps.Orders.BindTradesPath(filepath.Join(deps.Config.DataDir(), fmt.Sprintf("orders_%s.db", cfg.Name)))
		}
		deps.Orders.BindExecutionOptions(ormo.ExecutionOptions{
			StrictBacktest:     deps.StrictBacktest(),
			LegacyOrderMetrics: deps.StrictHistoricalReplay() && cfg.LegacyOrderMetrics(),
		})
	}
	for account := range deps.Accounts.Map() {
		deps.Strategies.EnsureAccount(account)
	}
	return nil
}

// RuntimeDependencies reports the explicit dependencies, or nil for
// zero-value traders.
func (t *Trader) RuntimeDependencies() *biz.RuntimeDeps {
	if t == nil {
		return nil
	}
	return t.runtime
}

func (t *Trader) strategyState() *engine.State {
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
		return t.runtime.AccountKey(account)
	}
	return account
}

func (t *Trader) orderManager(account string) accountpkg.IOrderMgr {
	if t != nil && t.runtime != nil && t.runtime.Trading != nil {
		return t.runtime.Trading.OrderManager(t.accountName(account))
	}
	return nil
}

func (t *Trader) OpenOrders(account string) (map[int64]*ormo.InOutOrder, *deadlock.Mutex) {
	if t != nil && t.runtime != nil && t.runtime.Orders != nil {
		return t.runtime.Orders.GetOpenODs(t.accountName(account))
	}
	return map[int64]*ormo.InOutOrder{}, &deadlock.Mutex{}
}

func (t *Trader) BatchState() *engine.BatchState {
	if t == nil {
		return nil
	}
	if state := (*engine.BatchState)(atomic.LoadPointer(&t.batchState)); state != nil {
		return state
	}
	state := engine.NewBatchState()
	if atomic.CompareAndSwapPointer(&t.batchState, nil, unsafe.Pointer(state)) {
		return state
	}
	return (*engine.BatchState)(atomic.LoadPointer(&t.batchState))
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

func (t *Trader) marketState() *marketstate.MarketState {
	if t != nil && t.runtime != nil {
		return t.runtime.Market
	}
	return nil
}

func (t *Trader) bindJobRuntime(job *strat.StratJob) {
	if job == nil || t == nil || t.runtime == nil {
		return
	}
	var prices *marketstate.PriceState
	if t.runtime.Market != nil {
		prices = t.runtime.Market.Prices
	}
	engine.Of(job).BindRuntimeMarket(prices, t.runtime.Clock)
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
		if exs.Scope != "" && !deps.OnRuntimeVenue(exs) {
			return nil, invalidRuntimeSeriesSymbol(evt)
		}
		// The market part: an instrument outside every market is only a back-test kline reference.
		// (scope, symbol) is unique in the catalog, so such a reference cannot shadow a market's symbol.
		if exs.Scope != "" && deps.OutsideMarkets(exs) {
			if !state.IsBacktest() ||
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
			return t.runtime.OutsideMarkets(owned)
		}
	}
	return t.runtime.OutsideMarkets(evt.Ins)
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
	return t.onEnvSeries(t.policy(), evt)
}

func (t *Trader) onEnvSeries(pol BarPolicy, evt *orm.DataSeries) (*ta.BarEnv, *errs.Error) {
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
	if t.runtime.OutsideMarkets(exs) &&
		(env.Exchange != exs.Scope || env.MarketType != "") {
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "reference environment %s_%s belongs to another market", exs.Symbol, evt.TimeFrame)
	}
	if pol.StaleEnvBar(t, env, evt, exs) {
		return nil, nil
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
	if t.runtime.OutsideMarkets(exs) {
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

func deliverDataOnlySeries(jobMap map[strat.JobKey]*strat.StratJob, evt *orm.DataSeries, exs *orm.Instrument, deps *biz.RuntimeDeps) {
	for job := range orderspkg.ExecutionInfoJobs(jobMap, deps) {
		deliverDataOnlyJob(job, evt, exs, strat.DataRoleCustom)
	}
}

func deliverDataOnlyJob(job *strat.StratJob, evt *orm.DataSeries, exs *orm.Instrument, role strat.DataRole) *strat.DataFields {
	if job.Strat.OnData == nil {
		return nil
	}
	fields := engine.Of(job).Eng().SetData(evt)
	engine.Of(job).SetWarmUp(evt.IsWarmUp)
	engine.Of(job).Eng().DeliverData(role, fields, exs, nil)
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
	pol := t.policy()
	if !evt.IsWarmUp {
		if err := pol.BeforeBar(t, evt, exs); err != nil {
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
		t.rollStage(pol, runs, evt, mevt, exs)
	}
	if !odMatch && !evt.IsWarmUp && pol.CoarseFallback() && t.hasCoarseFallbackOrders(runs, mevt.Sid, mevt) {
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
	env, errEnv := t.onEnvSeries(pol, evt)
	if errEnv != nil {
		t.Logger().Error(fmt.Sprintf("%s/%s OnEnvSeries fail", exs.Symbol, evt.TimeFrame), zap.Error(errEnv))
		return errEnv
	} else if env == nil {
		return nil
	}
	bar := barCtx{t: t, pol: pol, evt: evt, env: env, exs: exs, expired: pol.Expired(t, evt, exs)}
	return bar.feedAccounts(runs, odMatch, accOrders)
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
	market.Prices.SetBarPriceAt(t.barStampMS(evt), exs, closeVal)
	if mevt != evt && !evt.IsWarmUp {
		if raw, rawErr := mevt.CloseValue(); rawErr == nil {
			market.Prices.SetBarPriceAt(t.barStampMS(mevt), mevt.Ins, raw)
		}
	}
}

// barStampMS is the time a bar close is recorded with: when the runtime got it, but in a live run never later than
// the end of the bar, so that a replayed warm-up or late bar does not pass for a current price.
func (t *Trader) barStampMS(evt *orm.DataSeries) int64 {
	now := t.TimeMS()
	if core := t.coreState(); core != nil && core.IsLive() {
		return marketstate.StampMS(now, evt.EndMS)
	}
	return now
}

// rollStage handles contract rolls and expiry for a live bar, and tells every simulated manager that the series
// was observed.
func (t *Trader) rollStage(pol BarPolicy, runs *accountRunSet, evt, mevt *orm.DataSeries, exs *orm.Instrument) {
	if pol.ReconcileRolls() && exs.Combined && t.strategyState().FirstRollCheck(exs.ID) {
		rolls.ReconcileRolls(t.strategyState(), t.orderManager, exs.ID, t.Logger())
	}
	if mevt != evt {
		// the old leg of a roll is matched on the old contract's raw bar of this bar before the new leg is placed
		for _, m := range runs.managers {
			if book := rolls.RollBookOf(m.mgr); book != nil {
				book.Step(evt)
			}
		}
		rolls.PlaceRollEntries(t.strategyState(), t.orderManager, exs.ID, t.Logger())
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
		allOrders := t.OpenOrdersOf(run)
		if len(allOrders) > 0 {
			if run.mgr == nil {
				return errs.NewMsg(core.ErrRunTime, "order manager is not available for account %s", run.key)
			}
			if updateErr := run.mgr.UpdateByDataSeries(allOrders, mevt); updateErr != nil {
				return updateErr
			}
			accOrders[i] = stillOpen(allOrders)
		} else if run.bars != nil {
			if updateErr := run.bars.UpdateByDataSeries(nil, mevt); updateErr != nil {
				return updateErr
			}
		}
	}
	return nil
}

// openOrdersOf returns the account's open orders in execution order (a snapshot or the manager's cache).
func (t *Trader) OpenOrdersOf(run *accountRun) []*ormo.InOutOrder {
	run.openLock.Lock()
	orders := t.closedBarOpenOrders(run.openOds, run.bars)
	run.openLock.Unlock()
	return orders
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
	return t.OpenOrdersOf(run)
}

func (t *Trader) recordAccountSeriesObserved(runs *accountRunSet, sid int32, evt *orm.DataSeries) {
	if evt == nil || sid == 0 || evt.TimeFrame == "" {
		return
	}
	endMS := orderspkg.SeriesEndMSForMatch(evt)
	for i := range runs.runs {
		run := &runs.runs[i]
		if run.trades() && run.bars != nil {
			run.bars.RecordSeriesObserved(sid, evt.TimeFrame, endMS)
		}
	}
}

func (t *Trader) hasCoarseFallbackOrders(runs *accountRunSet, sid int32, evt *orm.DataSeries) bool {
	if evt == nil || sid == 0 || evt.TimeFrame == "" {
		return false
	}
	for i := range runs.runs {
		run := &runs.runs[i]
		if !run.trades() || run.bars == nil {
			continue
		}
		run.openLock.Lock()
		matched := false
		for _, od := range run.openOds {
			if od != nil && od.Status < ormo.InOutStatusFullExit && int32(od.Sid) == sid &&
				od.Timeframe == evt.TimeFrame && run.bars.EffectiveMatchTimeFrame(od, evt) == evt.TimeFrame {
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

// barCtx is one closed bar fanned out over the accounts: everything the account pipeline needs besides the
// account itself. It is passed by value and holds no pointer into the caller's stack, so a parallel policy can
// hand copies to goroutines without making the serial path allocate.
type barCtx struct {
	t       *Trader
	pol     BarPolicy
	evt     *orm.DataSeries
	env     *ta.BarEnv
	exs     *orm.Instrument
	expired bool // the bar arrived too late to open orders on
}

// feedAccounts runs the bar on every trading account. Serial and parallel differ only in the scheduler: the loop
// below hands each account to runAccount inline or to a goroutine, the work itself is the same.
func (b barCtx) feedAccounts(runs *accountRunSet, odMatch bool, accOrders accountOrders) *errs.Error {
	var accOdArr []string // the per-series order count only feeds the live log line
	if b.pol.LogsBars() && !b.evt.IsWarmUp {
		accOdArr = make([]string, 0, len(runs.runs))
	}
	fan := newFanOut(b.pol.Parallel())
	var runErr *errs.Error
	for i := range runs.runs {
		run := &runs.runs[i]
		if !run.trades() {
			continue
		}
		ods := b.t.accountBarOrders(run, i, odMatch, accOrders)
		if accOdArr != nil {
			accOdArr = append(accOdArr, accountOrderLog(run.key, ods, b.exs, b.evt.TimeFrame))
		}
		if fan != nil {
			fan.wg.Add(1)
			go func(bar barCtx) {
				defer fan.wg.Done()
				defer fan.recoverFail(run.key)
				if err := bar.runAccount(run, ods); err != nil {
					fan.fail(run.key, err)
				}
			}(b)
		} else if err := b.runAccount(run, ods); err != nil {
			if runErr != nil {
				b.t.Logger().Error("onAccountDataSeries fail", zap.String("account", run.key), zap.Error(err))
			} else {
				runErr = err
			}
		}
	}
	if fan != nil {
		runErr = fan.wait()
	}
	if len(accOdArr) > 0 {
		b.t.Logger().Info("OnSeries", zap.String("pair", b.exs.Symbol), zap.String("tf", b.evt.TimeFrame),
			zap.Strings("accOdNums", accOdArr))
	}
	return runErr
}

// runAccount delivers the bar to the jobs of one account: every job of the series, then the side-input jobs that
// subscribed to it, with the account's open orders. The jobs run inline in key order or, under a parallel policy,
// concurrently (their setup stays sequential).
func (b barCtx) runAccount(run *accountRun, curOrders []*ormo.InOutOrder) *errs.Error {
	t, evt := b.t, b.evt
	strategyState := t.strategyState()
	if strategyState == nil {
		return errs.NewMsg(core.ErrRunTime, "runtime strategy state is required for data series")
	}
	envKey := strat.EnvKey{Sid: evt.Sid, TF: evt.TimeFrame}
	jobs := strategyState.JobMapView(run.name, envKey)
	var infoJobs map[strat.JobKey]*strat.StratJob
	if infoJobMap := strategyState.InfoJobMapView(run.name); len(infoJobMap) > 0 {
		infoJobs = infoJobMap[series.DataSubKey(evt.Source, evt.Sid, evt.TimeFrame)]
	}
	if len(jobs) == 0 && len(infoJobs) == 0 {
		return nil
	}
	var handledJobs map[*strat.StratJob]bool
	if len(infoJobs) > 0 {
		handledJobs = make(map[*strat.StratJob]bool, len(jobs))
	}
	fan := newFanOut(b.pol.Parallel())
	for key, job := range orderedJobs(jobs, b.pol.OrderedJobs()) {
		if handledJobs != nil {
			handledJobs[job] = true
		}
		var fields *strat.DataFields
		if job.Strat.OnData != nil {
			fields = engine.Of(job).Eng().SetData(evt)
		}
		engine.Of(job).SetWarmUp(evt.IsWarmUp)
		engine.Of(job).Eng().InitBar(curOrders)
		if fan == nil {
			if err := t.onAccountDataSeriesJob(run.mgr, job, evt, fields, b.expired); err != nil {
				return err
			}
			continue
		}
		fan.wg.Add(1)
		go func(key string, job *strat.StratJob, fields *strat.DataFields) {
			defer fan.wg.Done()
			defer fan.recoverFail(key)
			if err := t.onAccountDataSeriesJob(run.mgr, job, evt, fields, b.expired); err != nil {
				fan.fail(key, err)
			}
		}(key, job, fields)
	}
	if fan != nil {
		if err := fan.wait(); err != nil {
			return err
		}
	}
	return t.onAccountInfoSeries(run.key, b.env, evt, infoJobs, handledJobs)
}

func (t *Trader) onAccountInfoSeries(account string, env *ta.BarEnv, evt *orm.DataSeries,
	infoJobs map[strat.JobKey]*strat.StratJob, handledJobs map[*strat.StratJob]bool) *errs.Error {
	isWarmup := evt.IsWarmUp
	key := series.DataSubKey(evt.Source, evt.Sid, evt.TimeFrame)
	for job := range orderspkg.ExecutionInfoJobs(infoJobs, t.runtime) {
		t.bindJobRuntime(job)
		if handledJobs[job] || engine.Of(job).Eng().HiddenDataSub(key) {
			continue
		}
		fields := engine.Of(job).Eng().SetData(evt)
		engine.Of(job).SetWarmUp(isWarmup)
		// orders requested and processed inside the callback are decided at this bar's close, on its timeframe
		engine.Of(job).WithDecisionTF(evt.TimeFrame, func() {
			engine.Of(job).Eng().DeliverData(strat.DataRoleInfo, fields, evt.Ins, env)
		})
		if job.Strat.OnBatchInfos != nil {
			AddBatchJob(t.runtime, t.BatchState(), account, evt.TimeFrame, job, env)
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

func (t *Trader) onAccountDataSeriesJob(odMgr accountpkg.IOrderMgr, job *strat.StratJob, evt *orm.DataSeries, fields *strat.DataFields, barExpired bool) *errs.Error {
	t.bindJobRuntime(job)
	account := job.Account
	if barExpired {
		engine.Of(job).Eng().ExpireProposal() // a waiting AI proposal is handed over as too late
	}
	engine.Of(job).Eng().BeforeBar(evt) // day roll, session open, suspension, queued rejections (OnEvent); warm-up bars only advance the tracker
	engine.Of(job).Eng().DeliverMain(fields)
	engine.Of(job).Eng().AfterBar(evt) // session close
	isWarmup := engine.Of(job).IsWarmUpState()
	isBatch := job.Strat.OnBatchJobs != nil
	if !barExpired {
		if isBatch {
			AddBatchJob(t.runtime, t.BatchState(), account, evt.TimeFrame, job, nil)
		}
	} else {
		entryNum := engine.Of(job).PendingEntryCount()
		if !isWarmup && entryNum > 0 { // only a live policy marks a bar expired
			t.Logger().Info("skip open orders by bar expired", zap.String("acc", account),
				zap.String("pair", t.seriesSymbol(evt)), zap.String("tf", evt.TimeFrame),
				zap.Int("num", entryNum))
			if strategyState := t.strategyState(); strategyState != nil {
				strategyState.AddAccFailOpens(account, strat.FailOpenBarTooLate, entryNum)
			}
			_ = engine.Of(job).DropEntryRequests()
		}
	}
	if !isWarmup {
		err := strat.CheckCustomExits(job)
		if t.tolerate(job, "custom exits", &err); err != nil {
			return err
		}
		if odMgr == nil {
			return errs.NewMsg(core.ErrRunTime, "order manager is not available for account %s", account)
		}
		if !isBatch || barExpired { // a batch job takes its reviews after OnBatchJobs
			t.strategyState().ApplyAdviceReview(job, reviewBook(odMgr)) // after the strategy's exits, which win
		}
		_, _, err = odMgr.ProcessOrders(job)
		if t.tolerate(job, "orders", &err); err != nil {
			return err
		}
	}
	return nil
}

// tolerate clears a transient venue or Hub failure of one job's bar: an error out of the data callback ends the
// run, which would leave open positions unmanaged. The next bar tries again.
func (t *Trader) tolerate(job *strat.StratJob, stage string, err **errs.Error) {
	if *err == nil || t.runtime.Core.IsBacktest() || !exacct.DegradedError(*err) {
		return
	}
	t.Logger().Warn("data callback failed transiently; the run continues", zap.String("stage", stage),
		zap.String("account", job.Account), zap.String("strategy", job.Strat.Name), zap.Error(*err))
	*err = nil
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
		if t.runtime.OutsideMarkets(exs) {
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
	if tradingDaysLeft(ins, orderspkg.SeriesEndMSForMatch(bar)) > guard {
		return
	}
	for _, m := range runs.managers {
		mgr := m.mgr
		if mgr == nil {
			continue
		}
		openOds, lock := t.OpenOrders(m.name)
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
