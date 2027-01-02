package orders

import (
	"cmp"
	"context"
	"fmt"
	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/execution/ledger"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/execution/sim"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

const ExitTagOCOCancel = "oco_cancel"

var _ accountpkg.SimOrderMgr = (*SimBroker)(nil)

type FuncHandleIOrder = func(order *ormo.InOutOrder) *errs.Error

// runtimeOrderConfig is the immutable, hot-path view of configuration needed
// by one order manager. It is copied when the manager is bound so Runtime
// order processing never consults the process-wide config facade.
type runtimeOrderConfig struct {
	orderType            string
	limitVolSecs         int
	stopEnterBars        int
	maxOpenOrders        int
	maxSimulOpen         int
	backtestNetCost      float64
	LegacyIntrabar       bool
	SlippageBps          float64
	volCapRate           float64 // bt_volume_cap_pct as a fraction
	liqIntrabar          bool    // bt_liquidation_intrabar
	reservePending       bool    // bt_reserve_pending_margin
	IntrabarAdverse      bool    // bt_intrabar_policy: adverse
	adverseTF            string  // bt_intrabar_adverse_tf; "" = the whole bar
	adverseSecs          float64 // adverseTF in seconds, 0 = the whole bar
	gapBars              int     // bt_gap_bars (also arms the delist exit)
	gapMinHours          float64 // bt_gap_min_hours
	delistPenaltyBps     float64 // bt_delist_penalty_bps (071)
	fundingApr           float64
	legacyApproxFunding  bool
	legacyExitPrice      bool // bt_legacy_exit_price: exits skip the price-tick rounding (backtest only)
	accountLeverage      float64
	accountMaxOpenOrders int
}

type fundingRatePoint = sim.FundingPoint

// decisionClockKey identifies the (strategy, instrument) pair a decision clock belongs to.
type decisionClockKey struct {
	strategy string
	sid      int64
}

type observedSeriesKey struct {
	sid       int32
	timeframe string
}

func (o *SimBroker) orderType() string {
	if o == nil {
		return ""
	}
	return o.RuntimeCfg.orderType
}

func (o *SimBroker) stopEnterBars() int {
	if o == nil {
		return 0
	}
	return o.RuntimeCfg.stopEnterBars
}

func (o *SimBroker) backtestNetCost() float64 {
	if o == nil {
		return 0
	}
	return o.RuntimeCfg.backtestNetCost
}

func (o *SimBroker) priceSafeExp(sid int32, side string, expMS int64) float64 {
	if o != nil && o.Prices != nil {
		return o.Prices.GetPriceSafeExpAt(o.priceNow(), sid, side, expMS)
	}
	return -1
}

func (o *SimBroker) priceExp(sid int32, side string, expMS int64) float64 {
	price := o.priceSafeExp(sid, side, expMS)
	if price < 0 {
		panic(fmt.Errorf("invalid symbol for price: %s", o.sidName(sid)))
	}
	return price
}

func (o *SimBroker) lastBarPrice(sid int32) float64 {
	if o != nil && o.Prices != nil {
		return o.Prices.GetLastBarPriceAt(sid)
	}
	return -1
}

// lastBarTime is the time the last bar price of an instrument was registered (0 = never).
func (o *SimBroker) lastBarTime(sid int32) int64 {
	if o != nil && o.Prices != nil {
		return o.Prices.GetLastBarTimeAt(sid)
	}
	return 0
}

// sidName is the symbol of an instrument id for messages ("sid N" when the catalog does not know it).
func (o *SimBroker) sidName(sid int32) string {
	if o != nil && o.Symbols != nil {
		if ins := o.Symbols.BySID(sid); ins != nil {
			return ins.Symbol
		}
	}
	return fmt.Sprintf("sid %d", sid)
}

// market is the market that serves an instrument of this manager's runtime (nil = none).
func (o *SimBroker) market(ins *orm.Instrument) *exgmarket.MarketCtx {
	if o == nil {
		return nil
	}
	return biz.InstrumentMarket(o.Symbols, o.Markets, ins)
}

// exchangeFor is the venue whose instrument rules (fees, precision, limits, leverage) apply to an instrument:
// the venue of its market. nil when no market of the runtime serves it.
func (o *SimBroker) ExchangeFor(ins *orm.Instrument) banexg.Venue {
	return o.market(ins).PaperExchange()
}

// instrument returns the catalog instrument of an order (nil when the catalog does not know it).
func (o *SimBroker) instrument(od *ormo.InOutOrder) *orm.Instrument {
	if o == nil || o.Symbols == nil || od == nil {
		return nil
	}
	if od.Sid > 0 {
		if ins := o.Symbols.BySID(int32(od.Sid)); ins != nil {
			return ins
		}
	}
	return nil
}

func (o *SimBroker) IsBacktest() bool {
	return o != nil && o.Backtest
}

func (o *SimBroker) setNoEnterUntil(account string, untilMS int64) {
	if o != nil && o.RuntimeCore != nil {
		o.RuntimeCore.SetNoEnterUntil(account, untilMS)
	}
}

func (o *SimBroker) checkWallets() bool {
	return o != nil && o.RuntimeCore != nil && o.RuntimeCore.ShouldCheckWallets()
}

func (o *SimBroker) stopAll() func() {
	if o == nil || o.RuntimeCore == nil {
		return nil
	}
	return o.RuntimeCore.StopAllFunc()
}

func (o *SimBroker) setBotRunning(running bool) {
	if o != nil && o.RuntimeCore != nil {
		o.RuntimeCore.SetBotRunning(running)
	}
}

func (o *SimBroker) setExit(od *ormo.InOutOrder, exitAt int64, tag, orderType string, limit float64) {
	if exitAt == 0 {
		exitAt = o.priceNow()
	}
	if od.ExitAt == 0 {
		if tag == "" {
			tag = core.ExitTagUnknown
		}
		od.ExitTag = tag
		od.ExitAt = exitAt
		od.DirtyMain = true
	}
	if od.Exit == nil {
		odSide := banexg.OdSideSell
		if od.Short {
			odSide = banexg.OdSideBuy
		}
		if o != nil && o.RuntimeCore != nil {
			o.RuntimeCore.AddSimOrder()
		}
		od.Exit = &ormo.ExOrder{
			TaskID:    od.TaskID,
			InoutID:   od.ID,
			Symbol:    od.Symbol,
			Enter:     false,
			OrderType: orderType,
			Side:      odSide,
			CreateAt:  exitAt,
			UpdateAt:  exitAt,
			Price:     limit,
			Amount:    od.Enter.Filled,
			Status:    ormo.OdStatusInit,
		}
		od.DirtyExit = true
		return
	}
	if orderType != "" {
		od.Exit.OrderType = orderType
		od.DirtyExit = true
	}
	if limit > 0 {
		od.Exit.Price = limit
		od.DirtyExit = true
	}
}

func (o *SimBroker) inSimOrderMatch() bool {
	return o != nil && o.RuntimeCore != nil && o.RuntimeCore.InSimOrderMatch()
}

func (o *SimBroker) canClose(od *ormo.InOutOrder, decisionTF string) bool {
	if od == nil || od.ExitTag != "" {
		return false
	}
	if od.Timeframe == "ws" || o.inSimOrderMatch() {
		return true
	}
	matchTf := o.baseMatchTimeFrame(od)
	if o.finerDecisionTF(decisionTF, matchTf) {
		matchTf = decisionTF
	}
	if ins := o.instrument(od); SessionCalendar(ins) != nil {
		return barsElapsed(ins, matchTf, od.RealEnterMS(), o.priceNow()) > 0.9
	}
	tfMSecs := int64(utils.TFToSecs(matchTf) * 1000)
	return float64(o.priceNow()-od.RealEnterMS()) > float64(tfMSecs)*0.9
}

// RecordFundingSeries records a non-warmup settled funding_rate event observed
// during backtest replay so OrderMgr can settle exact bilateral funding even
// when series events are fed directly without a backing database.
func (o *SimBroker) RecordFundingSeries(sid int32, evt *orm.DataSeries) {
	if o == nil || !o.IsBacktest() || evt == nil || evt.IsWarmUp || sid == 0 {
		return
	}
	rate, ok := evt.FloatValueDefault("rate")
	if !ok || math.IsNaN(rate) || math.IsInf(rate, 0) {
		return
	}
	atMS := evt.EndMS
	if atMS <= 0 {
		atMS = evt.TimeMS
	}
	if atMS <= 0 {
		return
	}
	o.fundingMu.Lock()
	defer o.fundingMu.Unlock()
	if o.fundingStreamed == nil {
		o.fundingStreamed = make(map[int32][]fundingRatePoint)
	}
	pts := o.fundingStreamed[sid]
	if n := len(pts); n > 0 && pts[n-1].AtMS == atMS {
		pts[n-1].Rate = rate
		return
	}
	o.fundingStreamed[sid] = append(pts, fundingRatePoint{AtMS: atMS, Rate: rate})
	// a position the ledger already holds is settled by this point when its time comes
	if w := o.Wallet; w != nil && w.Ledger() != nil {
		if li := w.Ledger().Insts[sid]; li != nil {
			w.Ledger().ObserveFunding(li, atMS, rate)
		}
	}
}

func (o *SimBroker) SymbolFundingPoints(sid int32) ([]fundingRatePoint, bool) {
	if o == nil || sid == 0 {
		return nil, false
	}
	o.fundingMu.Lock()
	if o.fundingLoaded == nil {
		o.fundingLoaded = make(map[int32]bool)
	}
	if o.fundingStored == nil {
		o.fundingStored = make(map[int32][]fundingRatePoint)
	}
	loaded := o.fundingLoaded[sid]
	repo := o.FundingRepo
	o.fundingMu.Unlock()

	if !loaded {
		var stored []fundingRatePoint
		if repo == nil && o.WalletDeps.Storage != nil {
			repo = ormSeries.NewSeriesRepo(o.WalletDeps.Storage)
		}
		if repo != nil {
			if exs := o.Symbols.BySID(sid); exs != nil && exs.ID > 0 {
				var startMS int64 = 0
				var endMS int64 = math.MaxInt64 / 2
				// settleEndMS is the last settlement a replay of this window may observe.
				var settleEndMS int64 = math.MaxInt64
				if cfg := o.WalletDeps.ConfigView(); cfg != nil && cfg.TimeRange != nil {
					if cfg.TimeRange.StartMS > 8*3600*1000 {
						startMS = cfg.TimeRange.StartMS - 8*3600*1000
					}
					if cfg.TimeRange.EndMS > 0 {
						// Rows are selected by interval open time; their settlement (EndMS) is checked below.
						endMS, settleEndMS = cfg.TimeRange.EndMS, cfg.TimeRange.EndMS
					}
				}
				info := orm.NewFundingRateSeriesInfo(orm.DefaultFundingRateTF)
				if rows, qErr := repo.QuerySeriesRange(o.ctx(), info, exs.ID, startMS, endMS, 0); qErr == nil && len(rows) > 0 {
					stored = make([]fundingRatePoint, 0, len(rows))
					for _, row := range rows {
						if row == nil {
							continue
						}
						rate, ok := extractFundingRateFloat(row.Values["rate"])
						if !ok {
							continue
						}
						atMS := row.EndMS
						if atMS <= 0 {
							atMS = row.TimeMS
						}
						if atMS > 0 && atMS <= settleEndMS {
							stored = append(stored, fundingRatePoint{AtMS: atMS, Rate: rate})
						}
					}
				}
			}
		}
		o.fundingMu.Lock()
		o.fundingLoaded[sid] = true
		o.fundingStored[sid] = stored
		o.fundingMu.Unlock()
	}

	o.fundingMu.Lock()
	stored := o.fundingStored[sid]
	streamed := o.fundingStreamed[sid]
	if len(stored) == 0 && len(streamed) == 0 {
		o.fundingMu.Unlock()
		return nil, false
	}
	merged := mergeFundingRatePoints(stored, streamed)
	o.fundingMu.Unlock()
	return merged, len(merged) > 0
}

func extractFundingRateFloat(raw any) (float64, bool) {
	switch v := raw.(type) {
	case float64:
		return v, !math.IsNaN(v) && !math.IsInf(v, 0)
	case float32:
		f := float64(v)
		return f, !math.IsNaN(f) && !math.IsInf(f, 0)
	case int:
		return float64(v), true
	case int64:
		return float64(v), true
	default:
		return 0, false
	}
}

func mergeFundingRatePoints(a, b []fundingRatePoint) []fundingRatePoint {
	return sim.MergeFundingPoints(a, b)
}

// settleBacktestFunding settles bilateral perpetual funding over (enterMS, exitMS]
// when real funding_rate data is available for od.Symbol (long pays positive rate
// and receives negative rate; short receives positive rate and pays negative rate).
// When no funding_rate series exists for the symbol, it falls back to addApproxFundingWithMode.
func FundingApproxCost(notional, aprPct float64, holdMS int64) float64 {
	return sim.ApproxFundingCost(notional, aprPct, holdMS)
}

// localExit closes od in the records at price (a raw price; 0 = the latest known one). An order that never
// filled is cancelled; a filled one is closed through the account ledger, which books the trade and returns
// its quantity and fees. A ledger rejection (the position is not sellable now) is returned as an error
// carrying the typed code, with the order left open.
func (o *SimBroker) LocalExit(od *ormo.InOutOrder, exitAt int64, tag string, price float64, msg, odType string) *errs.Error {
	if price == 0 {
		price = o.priceSafeExp(int32(od.Sid), "", marketstate.Day10MSecs)
		if price <= 0 {
			if od.Enter.Average > 0 {
				price = od.Enter.Average
			} else if od.Enter.Price > 0 {
				price = od.Enter.Price
			} else {
				price = od.InitPrice
			}
		}
	}
	if exitAt == 0 {
		exitAt = o.priceNow()
	}
	filled := od.Enter.Filled > 0
	if filled {
		hadExit, oldTag, oldAt := od.Exit, od.ExitTag, od.ExitAt
		if odType == "" {
			odType = banexg.OdTypeMarket
		}
		o.setExit(od, exitAt, tag, odType, price)
		rej, err := o.bookExit(od, price, exitAt, "")
		if err == nil && rej != nil {
			// undo the exit request: the position stays open
			od.Exit, od.ExitTag, od.ExitAt = hadExit, oldTag, oldAt
			o.surfaceReject(od, rej.Code, false)
			return errs.NewMsg(core.ErrRunTime, "exit of %s rejected: %s", od.Key(), rej.Code)
		}
		if err != nil {
			return err
		}
	} else {
		if od.Enter.Status < ormo.OdStatusClosed {
			od.Enter.Status = ormo.OdStatusClosed
			od.DirtyEnter = true
		}
		if odType == "" {
			odType = banexg.OdTypeMarket
		}
		o.setExit(od, exitAt, tag, odType, price)
		normOrderType(od.Exit)
		od.Exit.Status = ormo.OdStatusClosed
		od.Exit.Filled = od.Enter.Filled
		od.Exit.Average = od.Exit.Price
	}
	if od.Enter.Status < ormo.OdStatusClosed {
		od.Enter.Status = ormo.OdStatusClosed
		od.DirtyEnter = true
	}
	od.Status = ormo.InOutStatusFullExit
	if od.Exit.Average > 0 {
		price = od.Exit.Average
	}
	od.UpdateProfits(price)
	od.DirtyMain = true
	od.DirtyExit = true
	if msg != "" {
		od.SetInfo(ormo.KeyStatusMsg, msg)
	}
	return od.Save(o.ctx())
}

// ctx is the runtime's context the broker was bound to; order saves and local exits run under it.
func (o *SimBroker) ctx() context.Context { return o.RuntimeCore.Context() }

func (o *SimBroker) BindRuntimeDeps(deps *biz.RuntimeDeps) {
	o.RuntimeCore = deps.Core
	if o.RuntimeCore == nil {
		o.RuntimeCore, _ = core.NewState(nil)
	}
	o.Clock = deps.Clock
	o.Markets = deps.Markets
	o.Symbols = deps.Symbols
	if deps.Market != nil {
		o.Prices = deps.Market.Prices
	}
	if o.Clock == nil {
		o.Clock = btime.NewClockState(o.RuntimeCore.IsBacktest(), nil)
	}
	if o.Prices == nil {
		// A manager built without runtime prices owns them; their symbol parser is that of the only market.
		o.Prices = marketstate.NewPriceState()
	}
	// The manager keeps its own view of the runtime: defaults it filled in (core, clock, market) must not leak
	// into the caller's deps, so it owns a private copy built on a derived Env.
	own := *deps
	own.Env = deps.Env.With(func(e *rtenv.Env) {
		e.Core = o.RuntimeCore
		e.Clock = o.Clock
	})
	deps = &own
	if deps.Orders != nil {
		deps.Orders.SetLive(o.RuntimeCore.IsLive())
	}
	if deps.Market == nil {
		deps.Market = &marketstate.MarketState{Prices: o.Prices}
	} else if deps.Market.Prices == nil {
		deps.Market.Prices = o.Prices
	}
	if deps.Data == nil {
		deps.Data = data.NewRuntimeDeps(deps.Env, deps.Market, deps.Strategies, deps.Catalog, deps.Callbacks)
	}
	o.WalletDeps = deps
	o.Backtest = o.RuntimeCore.IsBacktest()
	o.live = false // a SimBroker never serves a live account
	o.RuntimeCfg = MakeRuntimeOrderConfig(deps, o.Account)
	if deps.Trading != nil {
		o.Wallet = deps.Trading.Wallet(o.Account)
	} else if o.Wallet == nil {
		// Without a runtime wallet registry the wallet belongs to this manager.
		o.Wallet = accountpkg.NewVenueBalances(o.Account)
	}
	biz.BindWalletOf(o.Wallet, deps)
}

func MakeRuntimeOrderConfig(deps *biz.RuntimeDeps, account string) runtimeOrderConfig {
	result := runtimeOrderConfig{}
	if deps.Config == nil {
		return result
	}
	cfg := deps.Config.View()
	if cfg == nil {
		return result
	}
	result.orderType = cfg.OrderType
	result.limitVolSecs = cfg.LimitVolSecs
	if result.limitVolSecs == 0 {
		result.limitVolSecs = 10
	}
	result.stopEnterBars = cfg.StopEnterBars
	result.maxOpenOrders = cfg.MaxOpenOrders
	result.maxSimulOpen = cfg.MaxSimulOpen
	result.backtestNetCost = cfg.BTNetCost
	if result.backtestNetCost == 0 {
		result.backtestNetCost = 15
	}
	result.LegacyIntrabar = cfg.LegacyIntrabar()
	result.SlippageBps = cfg.BTSlippageBps
	result.IntrabarAdverse = cfg.IntrabarAdverse()
	if result.IntrabarAdverse {
		result.adverseTF = cfg.IntrabarAdverseTF()
		if result.adverseTF != "" {
			result.adverseSecs = float64(utils.TFToSecs(result.adverseTF))
		}
	}
	result.reservePending = cfg.ReservePendingMargin()
	result.liqIntrabar = cfg.LiquidationIntrabar()
	result.volCapRate = cfg.VolumeCapRate()
	result.gapBars = cfg.BTGapBars
	result.gapMinHours = cfg.BTGapMinHours
	result.delistPenaltyBps = cfg.BTDelistPenaltyBps
	result.fundingApr = cfg.BTFundingApr
	result.legacyApproxFunding = cfg.LegacyApproxFunding()
	result.legacyExitPrice = cfg.LegacyExitPrice()
	result.accountLeverage = cfg.Leverage
	if acc := cfg.Accounts[account]; acc != nil {
		if acc.Leverage > 0 {
			result.accountLeverage = acc.Leverage
		}
		if acc.MaxOpenOrders > 0 {
			result.accountMaxOpenOrders = acc.MaxOpenOrders
		}
	}
	if binding, issue := cfg.BindAccount(account); issue == nil && binding.Type == banexg.MarketSpot {
		result.accountLeverage = 1 // a spot session is fully paid: no leverage applies whatever `leverage` says
	}
	return result
}

func (o *SimBroker) fireOdChange(od *ormo.InOutOrder, evt int) {
	if o.signalLog != nil {
		o.signalLog.fill(o.Account, od, evt)
	}
	o.WalletDeps.Trading.DashboardStreamFor(o.Account).Order(od, evt, "", true)
	if o.WalletDeps.Strategies != nil {
		o.WalletDeps.Strategies.FireOdChange(o.Account, od, evt)
	}
}

// taskID is the task of the manager's runtime order state, 0 without one.
func (o *SimBroker) taskID() int64 {
	if state := o.OrderState(); state != nil {
		return state.GetTaskID(o.Account)
	}
	return 0
}

// orderInstrument returns the instrument of an order through the manager-owned symbol catalog.
func (o *SimBroker) orderInstrument(od *ormo.InOutOrder) (*orm.Instrument, *errs.Error) {
	if o == nil || o.Symbols == nil {
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "runtime symbol state is required")
	}
	if ins := o.Symbols.BySID(int32(od.Sid)); ins != nil {
		return ins, nil
	}
	return nil, errs.NewMsg(core.ErrInvalidSymbol, "instrument %d (%s) not found in runtime symbol state", od.Sid, od.Symbol)
}

// walletsForOrder returns the runtime wallet of the manager's account. A
// manager without a runtime wallet registry owns its wallet.
func (o *SimBroker) WalletsForOrder() *accountpkg.VenueBalances {
	if o == nil {
		return nil
	}
	if o.Wallet == nil {
		if o.WalletDeps.Trading != nil {
			o.Wallet = o.WalletDeps.Trading.Wallet(o.Account)
		} else {
			o.Wallet = accountpkg.NewVenueBalances(o.Account)
		}
		biz.BindWalletOf(o.Wallet, o.WalletDeps)
	}
	return o.Wallet
}

func (o *SimBroker) ExecutionDeps() *biz.RuntimeDeps {
	return o.WalletDeps
}

func (o *SimBroker) refineTimeFrame(strategy, timeframe string) string {
	if o != nil && o.WalletDeps.Strategies != nil {
		return o.WalletDeps.Strategies.RefineTimeFrame(strategy, timeframe)
	}
	return timeframe
}

func SeriesEndMSForMatch(evt *orm.DataSeries) int64 {
	if evt == nil {
		return 0
	}
	if evt.EndMS > evt.TimeMS {
		return evt.EndMS
	}
	if evt.TimeFrame != "" {
		tfMS := int64(utils.TFToSecs(evt.TimeFrame)) * 1000
		if cal := SessionCalendar(evt.Ins); cal != nil {
			return cal.Bind(tfMS).BarEnd(evt.TimeMS)
		}
		return evt.TimeMS + tfMS
	}
	return evt.TimeMS
}

func (o *SimBroker) RecordSeriesObserved(sid int32, tf string, endMS int64) {
	if o == nil || sid == 0 || tf == "" || endMS <= 0 {
		return
	}
	key := observedSeriesKey{sid, tf}
	o.seenSeriesMu.Lock()
	if o.seenSeriesEndMS == nil {
		o.seenSeriesEndMS = make(map[observedSeriesKey]int64)
	}
	if endMS > o.seenSeriesEndMS[key] {
		o.seenSeriesEndMS[key] = endMS
	}
	o.seenSeriesMu.Unlock()
}

func (o *SimBroker) lastObservedSeriesEndMS(sid int32, tf string) int64 {
	if o == nil || sid == 0 || tf == "" {
		return 0
	}
	key := observedSeriesKey{sid, tf}
	o.seenSeriesMu.RLock()
	endMS := o.seenSeriesEndMS[key]
	o.seenSeriesMu.RUnlock()
	return endMS
}

// baseMatchTimeFrame is the timeframe od is matched on before any fallback to its run timeframe: the refine_tf of
// its strategy, or the finer decision clock of its (strategy, instrument) pair in a backtest (see stampDecisionTF).
func (o *SimBroker) baseMatchTimeFrame(od *ormo.InOutOrder) string {
	matchTf := o.refineTimeFrame(od.Strategy, od.Timeframe)
	if matchTf == "" {
		matchTf = od.Timeframe
	}
	if sub := o.decisionClock(od); sub != "" && o.finerDecisionTF(sub, matchTf) {
		return sub
	}
	return matchTf
}

// decisionClock returns the finest auxiliary timeframe the strategy has decided orders on for the instrument of od.
func (o *SimBroker) decisionClock(od *ormo.InOutOrder) string {
	if !o.IsBacktest() || !o.hasDecisionClock.Load() {
		return ""
	}
	o.decisionClockMu.RLock()
	tf := o.decisionClocks[decisionClockKey{od.Strategy, od.Sid}]
	o.decisionClockMu.RUnlock()
	return tf
}

// finerDecisionTF reports whether the decision timeframe tf is strictly finer than cur.
func (o *SimBroker) finerDecisionTF(tf, cur string) bool {
	if tf == "" || tf == cur {
		return false
	}
	secs := utils.TFToSecs(tf)
	return secs > 0 && secs < utils.TFToSecs(cur)
}

// stampDecisionTF records that the strategy decides orders of od's instrument on bars of the auxiliary timeframe tf,
// finer than the timeframe od is matched on. A backtest only has the bars closed by the decision time: from then on
// the orders of that (strategy, instrument) pair are matched on bars of tf, never on the synthetic path of the
// coarser run-timeframe bar containing the decision, whose high/low/close do not exist yet. Matching the pair's
// other orders (entries decided on the run timeframe, protections) on the same clock keeps the position state the
// auxiliary callbacks see in step with the fills.
func (o *SimBroker) stampDecisionTF(od *ormo.InOutOrder, tf string) {
	if od == nil || !o.IsBacktest() || !o.finerDecisionTF(tf, o.baseMatchTimeFrame(od)) {
		return
	}
	key := decisionClockKey{od.Strategy, od.Sid}
	o.decisionClockMu.Lock()
	if o.decisionClocks == nil {
		o.decisionClocks = make(map[decisionClockKey]string)
	}
	if cur := o.decisionClocks[key]; cur == "" || o.finerDecisionTF(tf, cur) {
		o.decisionClocks[key] = tf
	}
	o.decisionClockMu.Unlock()
	o.hasDecisionClock.Store(true)
	o.decisionStamps.Add(1)
	if o.RuntimeCore != nil {
		o.RuntimeCore.SetOrderMatchEnabled(tf, true)
	}
}

// deferToNextBar reports whether the pending order of od must skip the bar evt of a timeframe coarser than its
// decision clock. That happens when the finer bars of the instrument are not delivered (the signal came from another
// instrument's series): a decision inside the bar fills from the open of the next bar, instead of from the path of
// the bar that already closed.
func (o *SimBroker) deferToNextBar(od *ormo.InOutOrder, exOrder *ormo.ExOrder, evt *orm.DataSeries, matchTf string) bool {
	if evt == nil || exOrder == nil {
		return false
	}
	sub := o.decisionClock(od)
	if sub == "" || sub == matchTf || !o.finerDecisionTF(sub, matchTf) {
		return false
	}
	return exOrder.CreateAt >= evt.TimeMS+1000 && exOrder.CreateAt < SeriesEndMSForMatch(evt)
}

// effectiveMatchTimeFrame resolves the sub-bar matching timeframe for od, gracefully
// degrading to od.Timeframe on a coarse bar in backtests ONLY when no finer refine_tf
// sub-bar was delivered inside (evt.TimeMS, evtEndMS] (e.g. synthetic coarse-only tests).
func (o *SimBroker) EffectiveMatchTimeFrame(od *ormo.InOutOrder, evt *orm.DataSeries) string {
	if od == nil {
		return ""
	}
	matchTf := o.baseMatchTimeFrame(od)
	if evt == nil || matchTf == od.Timeframe || evt.TimeFrame == matchTf {
		return matchTf
	}
	if evt.TimeFrame == od.Timeframe && o.IsBacktest() {
		subSecs := utils.TFToSecs(matchTf)
		mainSecs := utils.TFToSecs(od.Timeframe)
		if subSecs > 0 && subSecs < mainSecs && o.lastObservedSeriesEndMS(int32(od.Sid), matchTf) <= seriesBarOpenMS(evt) {
			return od.Timeframe
		}
	}
	return matchTf
}

func (o *SimBroker) syncJobOrders(job *strat.StratJob) {
	if o == nil || job == nil {
		return
	}
	openOds, lock := o.OpenOrders()
	lock.Lock()
	curOrders := o.CachedOpenOrders(openOds)
	lock.Unlock()
	pending := engine.Of(job).PendingEntryCount()
	engine.Of(job).Eng().UpdateOrders(curOrders)
	if pending > 0 {
		engine.Of(job).AddOrderCount(pending)
	}
}

func (o *SimBroker) LegacyIntrabarEnabled() bool {
	return o != nil && o.IsBacktest() && o.RuntimeCfg.LegacyIntrabar
}

/*
ProcessOrders
Execute order entry and exit requests
Create pending orders, the returned orders are not actually entered or exited;
Backtest: the caller executes the entry/exit order according to the next bar and updates the status
Live trading: monitor the exchange to return the order status to update the entry and exit
执行订单入场出场请求
创建待执行订单，返回的订单实际并未入场或出场；
回测：调用方根据下一个bar执行入场/出场订单，更新状态
实盘：监听交易所返回订单状态更新入场出场
*/
func (o *SimBroker) processJobOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	if job == nil || !engine.Of(job).BeginOrderProcessing() {
		return nil, nil, nil
	}
	finished := false
	defer func() {
		if !finished {
			// Error paths leave the active drain so a later caller can retry. The
			// normal empty-queue path uses finishOrderProcessing below, which
			// atomically closes the producer hand-off race.
			engine.Of(job).EndOrderProcessing()
		}
	}()
	var entOrders, extOrders []*ormo.InOutOrder
	decisionTF := engine.Of(job).DecisionTF()
	// orders live on actual contracts: the one in effect for a job on a continuous instrument
	exs := job.Facts().Mapped()
	exitPairs := ""
	if job.Facts().Continuous() {
		exitPairs = strings.Join(job.Facts().ContractSymbols(), ",")
	}
	for {
		enters, exits := engine.Of(job).DrainOrderRequests()
		if exs == nil && (len(enters) > 0 || len(exits) > 0) {
			// a continuous instrument without a contract in effect cannot trade; requests are dropped
			return entOrders, extOrders, errs.NewMsg(core.ErrInvalidSymbol, "continuous instrument %s has no contract in effect", job.Ins.Symbol)
		}
		if len(enters) == 0 && len(exits) == 0 {
			if engine.Of(job).FinishOrderProcessing() {
				finished = true
				break
			}
			continue
		}
		var batchEntOrders, batchExtOrders []*ormo.InOutOrder
		var signal BacktestSignalRecord
		var reject func(*strat.EnterReq, string)
		signalLog := o.signalLog
		if signalLog != nil {
			signal = signalAt(job, o.priceNow())
			reject = func(req *strat.EnterReq, reason string) {
				signalLog.entry(signal, req, nil, reason)
			}
		}
		if len(enters) > 0 {
			rawNum := len(enters)
			logRejected := false
			for _, req := range enters {
				logRejected = logRejected || req.Log
			}
			var reasons map[string]int
			enters, reasons = o.allowOrderEnterObserved(exs, job.TimeFrame, enters, reject)
			if logRejected && len(enters) < rawNum {
				o.Logger().Warn("skip enters by allowOrderEnter", zap.Any("tags", reasons))
			}
			for _, ent := range enters {
				ent.DecisionTF = decisionTF
				if exs != job.Ins {
					ent.SignalSid = job.Ins.ID
				}
				iorder, err := o.enterOrder(exs, job.TimeFrame, ent, false)
				if signalLog != nil {
					reason := ""
					if err != nil {
						reason = err.Short()
					} else if iorder == nil {
						reason = "rejected"
					}
					signalLog.entry(signal, ent, iorder, reason)
				}
				if err != nil {
					return entOrders, extOrders, err
				}
				if iorder == nil {
					continue // refused: OnOrderChange has no order to report
				}
				batchEntOrders = append(batchEntOrders, iorder)
				entOrders = append(entOrders, iorder)
			}
		}
		if len(exits) > 0 {
			for _, exit := range exits {
				exit.DecisionTF = decisionTF
				pairs := exs.Symbol
				if exitPairs != "" {
					pairs = exitPairs
					exit.SignalSid = job.Ins.ID
				}
				iorders, err := o.ExitOpenOrders(pairs, exit)
				if signalLog != nil {
					reason := ""
					if err != nil {
						reason = err.Short()
					}
					signalLog.exit(signal, exit, iorders, reason)
				}
				if err != nil {
					return entOrders, extOrders, err
				}
				batchExtOrders = append(batchExtOrders, iorders...)
				extOrders = append(extOrders, iorders...)
			}
		}
		if len(batchEntOrders) > 0 || len(batchExtOrders) > 0 {
			o.syncJobOrders(job)
		}
		if job.Strat.OnOrderChange != nil && (len(batchEntOrders) > 0 || len(batchExtOrders) > 0) {
			for _, od := range batchEntOrders {
				job.Strat.OnOrderChange(job, od, strat.OdChgEnter)
			}
			for _, od := range batchExtOrders {
				job.Strat.OnOrderChange(job, od, strat.OdChgExit)
			}
		}
	}
	if len(entOrders) > 0 || len(extOrders) > 0 {
		o.syncJobOrders(job)
	}
	return entOrders, extOrders, nil
}

func (o *SimBroker) RelayOrders(orders []*ormo.InOutOrder) *errs.Error {
	taskId := o.taskID()
	for _, odr := range orders {
		exs, resolveErr := o.orderInstrument(odr)
		if resolveErr != nil || exs == nil {
			return errs.NewMsg(errs.CodeSymbolInvalid, "%s not found", odr.Symbol)
		}
		price := o.priceExp(exs.ID, odr.Enter.Side, marketstate.Day10MSecs)
		curTime := o.priceNow()
		od := &ormo.InOutOrder{
			IOrder: &ormo.IOrder{
				TaskID:    taskId,
				Symbol:    odr.Symbol,
				Sid:       int64(exs.ID),
				Timeframe: odr.Timeframe,
				Short:     odr.Short,
				Status:    odr.Status,
				EnterTag:  odr.EnterTag,
				InitPrice: odr.InitPrice,
				Stop:      odr.Stop,
				QuoteCost: odr.QuoteCost,
				ExitTag:   odr.ExitTag,
				Leverage:  odr.Leverage,
				EnterAt:   odr.EnterAt,
				ExitAt:    odr.ExitAt,
				Strategy:  odr.Strategy,
				StgVer:    odr.StgVer,
				Info:      odr.IOrder.Info,
				// ignore: MaxPftRate,MaxDrawDown,Profit,ProfitRate
			},
			Enter: &ormo.ExOrder{
				TaskID:    taskId,
				Symbol:    odr.Symbol,
				Enter:     true,
				OrderType: odr.Enter.OrderType,
				//OrderID:   odr.Enter.OrderID,
				Side:     odr.Enter.Side,
				CreateAt: curTime,
				UpdateAt: curTime,
				Price:    price,
				Amount:   odr.Enter.Amount,
				Status:   ormo.OdStatusInit,
			},
			Info:       make(map[string]interface{}),
			OCOGroup:   odr.OCOGroup,
			DirtyMain:  true,
			DirtyEnter: true,
		}
		if state := o.OrderState(); state != nil {
			od.BindState(state)
		}
		if odr.Exit != nil && odr.Exit.Filled > 0 {
			od.Enter.Amount -= odr.Exit.Filled
			od.QuoteCost = od.Enter.Price * od.Enter.Amount
		}
		if len(odr.Info) > 0 {
			maps.Copy(od.Info, odr.Info)
		}
		err := od.Save(o.ctx())
		if err == nil {
			if o.AfterEnter != nil {
				err = o.AfterEnter(od)
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (o *SimBroker) EnterOrder(exs *orm.Instrument, tf string, req *strat.EnterReq) (*ormo.InOutOrder, *errs.Error) {
	return o.enterOrder(exs, tf, req, true)
}

func (o *SimBroker) enterOrder(exs *orm.Instrument, tf string, req *strat.EnterReq, doCheck bool) (*ormo.InOutOrder, *errs.Error) {
	adjustable, err := o.entryLeverageAdjustable(exs, tf, req)
	if err != nil {
		return nil, err
	}
	isSpot := !adjustable // leverage is the caller's choice only where the rule set has an adjustable one
	if doCheck {
		enters, reasons := o.allowOrderEnter(exs, tf, []*strat.EnterReq{req})
		if len(enters) == 0 {
			o.Logger().Warn("skip enter by allowOrderEnter", zap.Any("reasons", reasons))
			return nil, nil
		}
	}
	o.resolveEntryLeverage(exs, req, isSpot)
	odSide := banexg.OdSideBuy
	if req.Short {
		odSide = banexg.OdSideSell
	}
	price := o.priceSafeExp(exs.ID, odSide, marketstate.PriceExpireMS)
	if price < 0 {
		return nil, errs.NewMsg(errs.CodeRunTime, "no valid price: %v", exs.Symbol)
	}
	legacyIntrabar := o.LegacyIntrabarEnabled()
	if LegacyEntryStopAlreadyCrossedWith(req.Short, req.Stop, price, legacyIntrabar) {
		req.Stop = 0
	}
	enterPrice := EntryInitPriceWith(req.Short, req.Stop, req.Limit, price, legacyIntrabar)
	od := o.newEntryOrder(exs, tf, req, odSide, enterPrice)
	o.stampDecisionTF(od, req.DecisionTF)
	o.applyEntryLimitInfo(od, exs, req)
	if req.Limit > 0 && req.Stop == 0 && strings.Contains(od.Enter.OrderType, banexg.OdTypeLimit) && price > 0 &&
		(req.Limit-price)*float64(1-2*b2i(req.Short)) >= 0 {
		// a limit order that already crosses the reference price takes liquidity (see takerLimitFill)
		od.SetInfo(ormo.OdInfoMktLimitEnter, 1)
	}
	o.applyEntryInfo(od, req)
	if err := applyEntryExitTriggers(od, req, enterPrice); err != nil {
		if err.Code != errs.CodeParamInvalid {
			return od, err
		}
		// a stop-loss/take-profit on the wrong side refuses this entry only, not the run
		o.reportRequestRejection(exs, tf, req, strat.RejectBadTrigger, err.Short())
		return nil, nil
	}
	if req.ClientID != "" {
		od.SetInfo(ormo.OdInfoClientID, req.ClientID)
	}
	for k, v := range req.Infos {
		od.SetInfo(k, v)
	}
	o.capEntry(od, req)
	if o.reservePendingEntry(exs, tf, req, od) {
		o.dropAdviceCap(od)
		return nil, nil
	}
	err = od.Save(o.ctx())
	if err != nil {
		return od, err
	}
	// a trading process is told by its order manager, after the command is journaled
	if id := req.AdviceEntryID(); id != "" && o.IsBacktest() && o.WalletDeps.Strategies != nil {
		o.WalletDeps.Strategies.NoteAdviceOrder(id, od.ID, "")
	}
	o.WalletDeps.Trading.DashboardStreamFor(o.Account).Order(od, strat.OdChgEnter, "", false)
	if o.AfterEnter != nil {
		err = o.AfterEnter(od)
	}
	return od, err
}

// reservePendingEntry is the bt_reserve_pending_margin gate of a new limit or stop entry: it must be payable (initial
// margin plus entry fee) on top of the entries that still wait for their fill, as an exchange freezes the margin of
// open orders. The reservation itself is derived from the order list (AccountLedger.PendingEntryNeed), so a fill,
// cancellation or expiry releases it. The check uses the ledger at the decision time, nothing of the coming bars.
func (o *SimBroker) reservePendingEntry(exs *orm.Instrument, tf string, req *strat.EnterReq, od *ormo.InOutOrder) (rejected bool) {
	if !o.RuntimeCfg.reservePending || !o.IsBacktest() || od.GetInfoInt64(ormo.OdInfoMktLimitEnter) != 0 ||
		!(od.Stop > 0 || req.Limit > 0 && strings.Contains(od.Enter.OrderType, banexg.OdTypeLimit)) {
		return false
	}
	l, li, err := o.LedgerInst(od)
	if err != nil || li.Cash {
		return false
	}
	openOds, lock := o.OpenOrders()
	lock.Lock()
	others := o.CachedOpenOrders(openOds)
	lock.Unlock()
	fits, need, funds := l.PendingEntryFits(od, others)
	if fits {
		return false
	}
	o.WalletsForOrder().RecordFundShortage(account.FundShortageEvent{Kind: account.FundShortEntryReject, Order: od.Key(), Coin: l.Base(),
		Required: need, Available: funds})
	o.reportRequestRejection(exs, tf, req, ledger.RejectInsufficientFundsPending, "")
	return true
}

// entryLeverageAdjustable reports whether the instrument's leverage is the caller's choice. What the instrument
// allows comes from its rule set: short selling, and whether leverage applies at all (a fully paid instrument has
// none). Without a rule set only contracts have adjustable leverage. A short refused by the rule set is reported
// and returned as the error.
func (o *SimBroker) entryLeverageAdjustable(exs *orm.Instrument, tf string, req *strat.EnterReq) (bool, *errs.Error) {
	adjustable := exs.Kind != orm.KindSpot
	if o.Symbols == nil {
		return adjustable, nil
	}
	rs, rErr := o.Symbols.RuleSet(exs.ID)
	if rErr != nil || rs == nil {
		return adjustable, nil
	}
	if req.Short {
		if why := rs.CanOpen(rule.Sell); why == rule.NoShort {
			o.reportRequestRejection(exs, tf, req, why.String(), "")
			return false, errs.NewMsg(core.ErrRunTime, "short order rejected for %s: %s", exs.Symbol, why.String())
		}
	}
	return rs.Margin().Mode == "leverage", nil
}

func (o *SimBroker) resolveEntryLeverage(exs *orm.Instrument, req *strat.EnterReq, isSpot bool) {
	if isSpot {
		req.Leverage = 1 // ignored where the rule set has no adjustable leverage
	}
	if req.Leverage != 0 {
		return
	}
	req.Leverage = 1
	if isSpot {
		return
	}
	exchange := o.ExchangeFor(exs)
	if exchange == nil {
		return
	}
	if exInfo := exchange.Info(); exInfo != nil && exInfo.FixedLvg {
		req.Leverage = fixedLeverage(exchange, exs.Symbol, o.Account)
	} else {
		req.Leverage = o.accountLeverage()
	}
}

func (o *SimBroker) newEntryOrder(exs *orm.Instrument, tf string, req *strat.EnterReq, odSide string, enterPrice float64) *ormo.InOutOrder {
	stgVer := 0
	if o.WalletDeps.Strategies != nil {
		stgVer, _ = o.WalletDeps.Strategies.Version(req.StratName)
	}
	curTimeMS := o.priceNow()
	taskId := o.taskID()
	od := &ormo.InOutOrder{
		IOrder: &ormo.IOrder{
			TaskID:    taskId,
			Symbol:    exs.Symbol,
			Sid:       int64(exs.ID),
			Timeframe: tf,
			Short:     req.Short,
			Status:    ormo.InOutStatusInit,
			EnterTag:  req.Tag,
			InitPrice: enterPrice,
			Stop:      req.Stop,
			Leverage:  req.Leverage,
			EnterAt:   curTimeMS,
			Strategy:  req.StratName,
			StgVer:    int64(stgVer),
		},
		Enter: &ormo.ExOrder{
			TaskID:    taskId,
			Symbol:    exs.Symbol,
			Enter:     true,
			OrderType: core.OrderTypeEnums[req.OrderType],
			Side:      odSide,
			Price:     req.Limit,
			Amount:    req.Amount,
			Status:    ormo.OdStatusInit,
			CreateAt:  curTimeMS,
			UpdateAt:  curTimeMS,
		},
		Info:       map[string]interface{}{},
		OCOGroup:   req.OCOGroup,
		DirtyMain:  true,
		DirtyEnter: true,
	}
	if state := o.OrderState(); state != nil {
		od.BindState(state)
	}
	return od
}

// applyEntryLimitInfo sets the order type and the stop-after window of a limit entry. A pure Stop entry (trigger
// price, no limit) expires only at an explicit EnterReq.StopBars; the stop_enter_bars default is for limit entries.
func (o *SimBroker) applyEntryLimitInfo(od *ormo.InOutOrder, exs *orm.Instrument, req *strat.EnterReq) {
	if req.Limit > 0 && req.OrderType == core.OrderTypeEmpty {
		od.Enter.OrderType = banexg.OdTypeLimit
	}
	if od.Enter.OrderType == "" {
		od.Enter.OrderType = o.orderType()
	}
	if req.Limit <= 0 {
		if req.Stop <= 0 || req.StopBars <= 0 {
			return
		}
	} else {
		if req.Stop == 0 {
			od.InitPrice = req.Limit
		}
		if req.StopBars == 0 {
			req.StopBars = o.stopEnterBars()
		}
	}
	if req.StopBars > 0 {
		stopAfter := barsAheadEndMS(exs, od.Timeframe, o.priceNow(), req.StopBars)
		od.SetInfo(ormo.OdInfoStopAfter, stopAfter)
		od.SetInfo(ormo.OdInfoStopBars, req.StopBars)
	}
}

func (o *SimBroker) applyEntryInfo(od *ormo.InOutOrder, req *strat.EnterReq) {
	if req.OCOGroup != "" {
		od.SetInfo(ormo.OdInfoOCOGroup, req.OCOGroup)
	}
	if req.SignalSid > 0 && o.Symbols != nil {
		// the order lives on this contract; the continuous instrument that signalled it owns it
		if sig := o.Symbols.BySID(req.SignalSid); sig != nil {
			od.SetSignal(sig.ID, sig.Symbol)
		}
	}
	od.SetInfo(ormo.OdInfoLegalCost, req.LegalCost)
	if req.CallbackPct > 0 {
		od.SetInfo(ormo.OdInfoCallbackPct, req.CallbackPct)
		if req.ActivationPrice > 0 {
			od.SetInfo(ormo.OdInfoActivePrice, req.ActivationPrice)
		}
	}
}

func applyEntryExitTriggers(od *ormo.InOutOrder, req *strat.EnterReq, enterPrice float64) *errs.Error {
	// a review that moved the stop of the waiting entry closer replaced the entry's own
	if req.StopLoss > 0 && od.GetInfoFloat64(ormo.OdInfoReviewStop) == 0 {
		err := od.SetExitTrigger(ormo.OdInfoStopLoss, &ormo.ExitTrigger{
			Price: req.StopLoss,
			Limit: req.StopLossLimit,
			Rate:  req.StopLossRate,
			Tag:   req.StopLossTag,
		}, enterPrice)
		if err != nil {
			return err
		}
	}
	if len(req.TakeProfits) > 0 {
		od.SetTakeProfits(takeProfitRungs(req.TakeProfits))
	} else if req.TakeProfit > 0 {
		if req.CrossedStop > 0 {
			// the take-profit was set against the Stop price; the market entry may already be beyond it
			enterPrice = req.CrossedStop
		}
		return od.SetExitTrigger(ormo.OdInfoTakeProfit, &ormo.ExitTrigger{
			Price: req.TakeProfit,
			Limit: req.TakeProfitLimit,
			Rate:  req.TakeProfitRate,
			Tag:   req.TakeProfitTag,
		}, enterPrice)
	}
	return nil
}

func takeProfitRungs(tps []strat.TakeProfitTarget) []*ormo.TPLadderRung {
	rungs := make([]*ormo.TPLadderRung, len(tps))
	for idx, tp := range tps {
		exitRate := tp.ExitRate
		if exitRate == 0 && len(tps) == 1 {
			exitRate = 1
		}
		rungs[idx] = &ormo.TPLadderRung{
			Price:             tp.Price,
			Val:               tp.Val,
			Rate:              tp.Rate,
			Limit:             tp.Limit,
			ExitRate:          exitRate,
			MoveSLToBreakeven: tp.MoveSLToBreakeven,
			Tag:               tp.Tag,
		}
	}
	return rungs
}

func LegacyEntryStopAlreadyCrossedWith(short bool, stop, price float64, legacyIntrabar bool) bool {
	if !legacyIntrabar || stop <= 0 {
		return false
	}
	if short {
		return price <= stop
	}
	return price > stop
}

func EntryInitPriceWith(short bool, stop, limit, price float64, legacyIntrabar bool) float64 {
	if !legacyIntrabar {
		if short && stop > 0 && stop < price {
			if limit > stop {
				return limit
			}
			return stop
		}
		if !short && stop > price {
			if limit > 0 && limit < stop {
				return limit
			}
			return stop
		}
	}
	if short && limit > price {
		return limit
	}
	if !short && limit > 0 && limit < price {
		return limit
	}
	return price
}

func (o *SimBroker) ExitOpenOrders(pairs string, req *strat.ExitReq) ([]*ormo.InOutOrder, *errs.Error) {
	matches, err := o.selectExitMatches(pairs, req)
	if err != nil || len(matches) == 0 {
		return nil, err
	}
	exitAmount := exitTargetAmount(matches, req)
	isTakeProfit, err := o.exitIsTakeProfit(matches, req)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(matches, func(a, b *ormo.InOutOrder) int {
		return compareExitOrders(a, b, isTakeProfit || req.FilledOnly, o.exitValue)
	})
	var result []*ormo.InOutOrder
	for i, od := range matches {
		if !req.Force && !o.canClose(od, req.DecisionTF) {
			continue
		}
		if exitAmount < od.Enter.Amount*0.01 {
			if isTakeProfit {
				// reset TakeProfit for remaining orders
				// 剩余订单重置TakeProfit
				err = o.resetRemainingTakeProfit(matches[i:])
			}
			return result, err
		}
		part, rate, err := o.exitMatchedOrder(od, req, exitAmount, isTakeProfit)
		if err != nil {
			return result, err
		}
		if part != nil {
			exitAmount -= part.Enter.Amount * rate
			result = append(result, part)
		}
	}
	return result, nil
}

// selectExitMatches collects the open orders an exit request applies to.
func (o *SimBroker) selectExitMatches(pairs string, req *strat.ExitReq) ([]*ormo.InOutOrder, *errs.Error) {
	openOds, lock := o.OpenOrders()
	if req.OrderID > 0 {
		// Specify the exact order ID to exit 精确指定退出的订单ID
		lock.Lock()
		od, ok := openOds[req.OrderID]
		lock.Unlock()
		if !ok {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "req orderId not found: %d", req.OrderID)
		}
		req.Force = true
		return []*ormo.InOutOrder{od}, nil
	}
	pairMap := make(map[string]bool)
	for _, p := range strings.Split(pairs, ",") {
		if p != "" {
			pairMap[p] = true
		}
	}
	var matches []*ormo.InOutOrder
	lock.Lock()
	for _, od := range openOds {
		if exitReqMatches(od, req, pairMap) {
			matches = append(matches, od)
		}
	}
	lock.Unlock()
	return matches, nil
}

func exitReqMatches(od *ormo.InOutOrder, req *strat.ExitReq, pairMap map[string]bool) bool {
	if req.StratName != "" && od.Strategy != req.StratName {
		return false
	}
	if req.SignalSid > 0 && od.SignalSid() != req.SignalSid {
		return false
	}
	if len(pairMap) > 0 && !pairMap[od.Symbol] {
		return false
	}
	if req.Dirt != core.OdDirtBoth && (req.Dirt == core.OdDirtShort) != od.Short {
		return false
	}
	if req.EnterTag != "" && od.EnterTag != req.EnterTag {
		return false
	}
	if od.ExitTag != "" || (od.Exit != nil && od.Exit.Amount > 0) {
		// Order Exited 订单已退出
		return false
	}
	// A split can leave a floating point remainder between Amount and Filled: compare with AmtDust.
	if req.UnFillOnly && od.Enter.Filled > 0 && od.Enter.Amount-od.Enter.Filled <= core.AmtDust {
		return false
	}
	return !(req.FilledOnly && od.Enter.Filled < core.AmtDust)
}

// exitTargetAmount is the amount an exit request should close across matches.
func exitTargetAmount(matches []*ormo.InOutOrder, req *strat.ExitReq) float64 {
	useRate := req.ExitRate > 0 && req.ExitRate < 1
	if !useRate && req.Amount > 0 {
		return req.Amount
	}
	// Calculate the amount to withdraw 计算要退出的数量
	// (summed in order-id order: the open orders come from a map, and the sum decides lot rounding)
	SortOrdersByID(matches)
	allAmount := float64(0)
	for _, od := range matches {
		allAmount += od.Enter.Amount
		if od.Exit != nil {
			allAmount -= od.Exit.Amount
		}
	}
	if useRate {
		return allAmount * req.ExitRate
	}
	return allAmount
}

// exitIsTakeProfit reports whether a limit exit lies beyond the current price, so it rests as a take-profit.
func (o *SimBroker) exitIsTakeProfit(matches []*ormo.InOutOrder, req *strat.ExitReq) (bool, *errs.Error) {
	if req.Limit <= 0 || !core.IsLimitOrder(req.OrderType) {
		return false, nil
	}
	sid := matches[0].Sid
	for _, od := range matches[1:] {
		if od.Sid != sid {
			return false, errs.NewMsg(errs.CodeParamInvalid, "ExitReq.Limit invalid for multi pairs")
		}
	}
	odSide := ""
	if req.Dirt == core.OdDirtLong {
		odSide = banexg.OdSideSell
	} else if req.Dirt == core.OdDirtShort {
		odSide = banexg.OdSideBuy
	}
	price := o.priceExp(int32(sid), odSide, marketstate.Day10MSecs)
	return price > 0 && (req.Limit-price)*float64(req.Dirt) > 0, nil
}

func (o *SimBroker) resetRemainingTakeProfit(rest []*ormo.InOutOrder) *errs.Error {
	for _, odr := range rest {
		if err := odr.SetTakeProfit(nil); err != nil {
			return err
		}
		if _, err := o.postOrderExit(odr); err != nil {
			return err
		}
	}
	return nil
}

// exitMatchedOrder exits (or re-arms the take-profit of) one matched order and returns the exited part with the
// exit rate that was applied.
func (o *SimBroker) exitMatchedOrder(od *ormo.InOutOrder, req *strat.ExitReq, exitAmount float64, isTakeProfit bool) (*ormo.InOutOrder, float64, *errs.Error) {
	if req.FilledOnly && od.Enter.Amount-od.Enter.Filled > core.AmtDust {
		// Only exit the entered orders, the current order is partially entered and divided into sub-orders
		// 只退出已入场的订单，当前订单部分入场，切分成子订单
		cutAmt := min(exitAmount, od.Enter.Filled)
		part := od.CutPart(cutAmt, 0)
		if err := od.Save(o.ctx()); err != nil {
			return nil, 0, err
		}
		od = part
	}
	q := req.Clone()
	q.ExitRate = min(1, exitAmount/od.Enter.Amount)
	if isTakeProfit && od.Status >= ormo.InOutStatusPartEnter {
		err := od.SetTakeProfit(&ormo.ExitTrigger{
			Price: q.Limit,
			Limit: q.Limit,
			Rate:  q.ExitRate,
			Tag:   q.Tag,
		})
		if err != nil {
			return nil, 0, err
		}
		part, err := o.postOrderExit(od)
		return part, q.ExitRate, err
	}
	part, err := o.exitOrder(od, q)
	return part, q.ExitRate, err
}

// CompareExitOpenOrders orders two open orders for closing by the value they hold and leave unfilled at their
// entry reference price: contracts x face / price in the settlement coin for an inverse order, else quantity x price.
func CompareExitOpenOrders(a, b *ormo.InOutOrder, preferFilled bool) int {
	return compareExitOrders(a, b, preferFilled, ledgerExitValue)
}

// exitValueFn values qty of an order at its InitPrice; inverse reports a value in the settlement coin.
type exitValueFn func(od *ormo.InOutOrder, qty float64) (value float64, inverse bool)

func ledgerExitValue(od *ormo.InOutOrder, qty float64) (float64, bool) {
	if l := od.Ledger(); l != nil && l.Inverse {
		return od.Notional(od.InitPrice, qty), true
	}
	return qty * od.InitPrice, false
}

// exitValue is ledgerExitValue for this broker: an order that never filled has no ledger terms yet, so an inverse
// one is valued with its market's contract size.
func (o *SimBroker) exitValue(od *ormo.InOutOrder, qty float64) (float64, bool) {
	if od.Ledger() == nil {
		if ins := o.instrument(od); ins != nil && ins.Inverse && od.InitPrice > 0 {
			face := 1.0
			if venue := o.ExchangeFor(ins); venue != nil {
				if market, err := venue.GetMarket(ins.Symbol); err == nil && market != nil && market.ContractSize > 0 {
					face = market.ContractSize
				}
			}
			return qty * face / od.InitPrice, true
		}
	}
	return ledgerExitValue(od, qty)
}

func compareExitOrders(a, b *ormo.InOutOrder, preferFilled bool, value exitValueFn) int {
	fillA, invA := value(a, a.Enter.Filled)
	fillB, invB := value(b, b.Enter.Filled)
	// values are compared to the cent, coin values to 1e-8
	scale := 100.0
	if invA || invB {
		scale = 1e8
	}
	fillChg := cmp.Compare(math.Round(fillA*scale), math.Round(fillB*scale))
	// For profit taking or filled only, descending order by filled amount.
	// 对于止盈或退出已入场的，优先按已入场金额降序
	if preferFilled && fillChg != 0 {
		// 止盈单，优先按入场金额倒序
		return -fillChg
	}
	costA, _ := value(a, a.Enter.Amount)
	unfillA := costA - fillA
	costB, _ := value(b, b.Enter.Amount)
	unfillB := costB - fillB
	// First, in descending order by unsold amount. 首先按未成交金额倒序
	res := cmp.Compare(math.Round(unfillB*scale), math.Round(unfillA*scale))
	if res != 0 {
		return res
	}
	// Secondly, in ascending order by deposit amount 其次按已入场金额升序
	if fillChg != 0 {
		return fillChg
	}
	// Last entry time ascending, tie-break by ID for determinism
	enterDiff := a.RealEnterMS() - b.RealEnterMS()
	if enterDiff < 0 {
		return -1
	}
	if enterDiff > 0 {
		return 1
	}
	if a.ID < b.ID {
		return -1
	}
	if a.ID > b.ID {
		return 1
	}
	return 0
}

func (o *SimBroker) ExitOrder(od *ormo.InOutOrder, req *strat.ExitReq) (*ormo.InOutOrder, *errs.Error) {
	if od.ExitTag != "" || (od.Exit != nil && od.Exit.Amount > 0) {
		// Exit一旦有值，表示全部退出
		return nil, nil
	}
	if req.Dirt != 0 && (req.Dirt < 0) != od.Short {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "`ExitReq.Dirt` mismatch with Order")
	}
	if req.Limit > 0 && core.IsLimitOrder(req.OrderType) {
		odSide := ""
		if req.Dirt == core.OdDirtLong {
			odSide = banexg.OdSideSell
		} else if req.Dirt == core.OdDirtShort {
			odSide = banexg.OdSideBuy
		}
		price := o.priceExp(int32(od.Sid), odSide, marketstate.Day10MSecs)
		if price > 0 && (req.Limit-price)*float64(req.Dirt) > 0 {
			// It is a valid limit order, set to take profit
			// 是有效的限价出场单，设置到止盈中
			_ = od.SetTakeProfit(&ormo.ExitTrigger{
				Price: req.Limit,
				Rate:  req.ExitRate,
				Tag:   req.Tag,
			})
			return o.postOrderExit(od)
		}
	}
	return o.exitOrder(od, req)
}

func (o *SimBroker) exitOrder(od *ormo.InOutOrder, req *strat.ExitReq) (*ormo.InOutOrder, *errs.Error) {
	o.stampDecisionTF(od, req.DecisionTF)
	// It has been confirmed externally that it is not a limit price stop profit
	// 外部已确认不是限价止盈
	odType := core.OrderTypeEnums[req.OrderType]
	if odType == "" {
		odType = o.orderType()
	}
	if req.ExitRate < 0.99 && req.ExitRate > 0 {
		// The portion to be exited is less than 99%, so a small order is split out for exit.
		// 要退出的部分不足99%，分割出一个小订单，用于退出。
		part := o.CutOrder(od, req.ExitRate, 0)
		if part == nil {
			// less than half a quantity step: nothing the instrument can trade. The request is not dropped
			// silently: it is counted as a below_lot rejection (report rejectCounts, EvtOrderRejected). The
			// order stays open and is not marked rejected.
			o.noteReject(od, rule.BelowLot.String(), false)
			return nil, nil
		}
		req.ExitRate = 1
		err := od.Save(o.ctx())
		if err != nil {
			o.Logger().Error("save cutPart parent order fail", zap.String("key", od.Key()), zap.Error(err))
		}
		return o.exitOrder(part, req)
	}
	if !req.Force && !o.forceClose {
		// a strategy's exit the ledger would refuse now (bought today on a T+1 market, suspended) is not
		// placed: the rejection is recorded on the order and the position stays open
		if rej := o.exitRejection(od, ""); rej != nil {
			o.surfaceReject(od, rej.Code, false)
			od.DirtyInfo = true
			return nil, nil
		}
	}
	o.setExit(od, 0, req.Tag, odType, req.Limit)
	if req.Limit > 0 && core.IsLimitOrder(req.OrderType) {
		// reached here only when the limit does not rest beyond the price (ExitOrder routes those to take-profit)
		od.SetInfo(ormo.OdInfoMktLimitExit, 1)
	}
	return o.postOrderExit(od)
}

func (o *SimBroker) postOrderExit(od *ormo.InOutOrder) (*ormo.InOutOrder, *errs.Error) {
	err := od.Save(o.ctx())
	if err != nil {
		return od, err
	}
	o.WalletDeps.Trading.DashboardStreamFor(o.Account).Order(od, strat.OdChgExit, "", false)
	if o.AfterExit != nil {
		err = o.AfterExit(od)
	}
	return od, err
}

/*
UpdateByDataSeries
Use the price to update the profit of the order, etc. It may trigger a margin call
使用价格更新订单的利润等。可能会触发爆仓
*/
func (o *SimBroker) UpdateOrderProfits(allOpens []*ormo.InOutOrder, evt *orm.DataSeries) *errs.Error {
	if evt == nil {
		return nil
	}
	closeVal, err := evt.CloseValue()
	if err != nil {
		return errs.New(core.ErrInvalidBars, err)
	}
	highVal, err := evt.HighValue()
	if err != nil {
		return errs.New(core.ErrInvalidBars, err)
	}
	lowVal, lowErr := evt.LowValue()
	if lowErr != nil {
		lowVal = closeVal
	}
	symbol := evt.Symbol()
	tf := evt.TimeFrame
	// orders are valued at raw prices; their price levels (trailing, protections) live in the fed price space
	rawClose := closeVal
	if factor := evt.AdjFactor(); factor > 0 && factor != 1 {
		rawClose = closeVal / factor
	}
	for _, od := range allOpens {
		if od.Symbol != symbol || od.Status >= ormo.InOutStatusFullExit {
			continue
		}
		matchTf := o.EffectiveMatchTimeFrame(od, evt)
		if tf != matchTf {
			continue
		}
		od.UpdateProfits(rawClose)
		if od.Status < ormo.InOutStatusPartEnter {
			// Entry not filled yet: trailing must start from the fill, not the signal bar.
			continue
		}
		activePrice := od.GetInfoFloat64(ormo.OdInfoActivePrice)
		if activePrice > 0 {
			if od.Short && activePrice >= min(lowVal, closeVal) || !od.Short && activePrice <= max(highVal, closeVal) {
				od.SetInfo(ormo.OdInfoActivePrice, 0)
			} else {
				continue
			}
		}
		bestRef := highVal
		if od.Short {
			bestRef = lowVal
		}
		if bestRef > 0 {
			if err := od.UpdateTrailing(bestRef); err != nil {
				return err
			}
		}
		err := od.UpdateTrailing(closeVal)
		if err != nil {
			return err
		}
	}
	return nil
}

func seriesOHLCVCompat(evt *orm.DataSeries) *orm.SeriesOHLCV {
	if evt == nil {
		return nil
	}
	view, err := evt.OHLCV(evt.Ins)
	if err != nil {
		return nil
	}
	return view
}

// CutOrder splits part of od into a new order record. Money and positions are not touched: the account
// ledger holds them per instrument, not per order.
//
// The part of a filled order is a quantity the instrument can trade: it is rounded to the nearest quantity
// step. A part that rounds to nothing returns nil (there is nothing to split off); when nothing would be
// left, od itself is returned: the whole order is the part.
func (o *SimBroker) CutOrder(od *ormo.InOutOrder, enterRate, exitRate float64) *ormo.InOutOrder {
	amount := od.Enter.Amount * enterRate
	if w := o.Wallet; w != nil && w.Ledger() != nil && od.Enter.Filled > 0 {
		if li := w.Ledger().Insts[int32(od.Sid)]; li != nil && li.Step > 0 {
			steps := math.Floor(amount/li.Step + 0.5 - 1e-6)
			if steps < 1 {
				return nil
			}
			amount = li.Inst.Quantity(int64(steps))
			if amount > od.Enter.Filled-li.Step*0.5 {
				return od
			}
		}
	}
	return od.CutPart(amount, od.Enter.Amount*exitRate)
}

/*
finishOrder
It will be saved internally to the database during the actual trading.
实盘时内部会保存到数据库。
*/
func (o *SimBroker) finishOrder(od *ormo.InOutOrder) *errs.Error {
	if o != nil {
		o.dropAdviceCap(od)
	}
	od.UpdateProfits(0)
	err := od.Save(o.ctx())
	if o != nil {
		account := o.WalletDeps.DefaultAccount
		if account == "" {
			account = o.Account
		}
		if o.WalletDeps.Strategies != nil && o.RuntimeCore != nil && o.OrderState() != nil && o.Account == account {
			if cfg := o.WalletDeps.Strategies.GetStratPerf(int32(od.Sid), od.Strategy); cfg != nil && cfg.Enable {
				if err2 := o.WalletDeps.Strategies.CalcJobScores(o.OrderState(), account, int32(od.Sid), od.Timeframe, od.Strategy); err2 != nil {
					o.Logger().Error("calc job performance fail", zap.Error(err2),
						zap.Strings("job", []string{od.Symbol, od.Timeframe, od.Strategy}))
				}
			}
		}
	}
	return err
}

// fixedLeverage is the leverage a venue with FixedLvg imposes on symbol: the first tier of its leverage brackets,
// 0 when the venue knows no brackets.
func fixedLeverage(exchange banexg.Venue, symbol, account string) float64 {
	brackets, ok := exgvenue.Capability[banexg.LeverageBrackets](exchange)
	if !ok {
		return 0
	}
	leverage, _ := brackets.GetLeverage(symbol, 0, account)
	return leverage
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}
