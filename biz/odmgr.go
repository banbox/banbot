package biz

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/com"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rule"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/banbox/banexg/utils"
	"github.com/sasha-s/go-deadlock"
	"go.uber.org/zap"
)

const ExitTagOCOCancel = "oco_cancel"

type IOrderMgr interface {
	ProcessOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error)
	EditOrder(od *ormo.InOutOrder, action string)
	RelayOrders(orders []*ormo.InOutOrder) *errs.Error
	EnterOrder(exs *orm.Instrument, tf string, req *strat.EnterReq) (*ormo.InOutOrder, *errs.Error)
	ExitOpenOrders(pairs string, req *strat.ExitReq) ([]*ormo.InOutOrder, *errs.Error)
	ExitOrder(od *ormo.InOutOrder, req *strat.ExitReq) (*ormo.InOutOrder, *errs.Error)
	UpdateByDataSeries(allOpens []*ormo.InOutOrder, evt *orm.DataSeries) *errs.Error
	ExitAndFill(orders []*ormo.InOutOrder, req *strat.ExitReq) *errs.Error
	OnEnvEnd(evt *orm.DataSeries) *errs.Error
	CleanUp() *errs.Error
}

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
	legacyIntrabar       bool
	slippageBps          float64
	gapBars              int     // bt_gap_bars (also arms the delist exit)
	gapMinHours          float64 // bt_gap_min_hours
	delistPenaltyBps     float64 // bt_delist_penalty_bps (071)
	fundingApr           float64
	legacyApproxFunding  bool
	accountLeverage      float64
	accountMaxOpenOrders int
}

type fundingRatePoint = execution.FundingPoint

type observedSeriesKey struct {
	sid       int32
	timeframe string
}

type OrderMgr struct {
	callBack        func(order *ormo.InOutOrder, isEnter bool)
	afterEnter      FuncHandleIOrder
	afterExit       FuncHandleIOrder
	prices          *com.PriceState
	clock           *btime.ClockState
	markets         *exg.Markets
	dump            *orm.DumpSink
	runtimeCore     *core.State
	symbols         *orm.Catalog
	wallet          *BanWallets
	walletDeps      RuntimeDeps
	runtimeCfg      runtimeOrderConfig
	Account         string
	BarMS           int64
	simulOpen       int // Simultaneously open number in the current bar
	simulOpenSt     map[string]int
	seenSeriesMu    sync.RWMutex
	seenSeriesEndMS map[observedSeriesKey]int64
	signalLog       *BacktestSignalLog
	// sortedOpens caches the backtest order of the account's open orders, guarded by the open-order lock.
	sortedOpens []*ormo.InOutOrder

	fundingMu       sync.Mutex
	fundingRepo     orm.SeriesRepo
	fundingLoaded   map[int32]bool
	fundingStored   map[int32][]fundingRatePoint
	fundingStreamed map[int32][]fundingRatePoint

	// rejects counts the orders the account ledger refused, by instrument and code (see surfaceReject).
	rejects map[rejectKey]int
	// forceClose marks the final close of a run: a close the rules would refuse now (T+N locks, suspension) is
	// booked as a fact instead of leaving the position open.
	forceClose bool
}

func accountMaxOpenOrders(accounts map[string]*config.AccountConfig, account string) int {
	if acc := accounts[account]; acc != nil && acc.MaxOpenOrders > 0 {
		return acc.MaxOpenOrders
	}
	return 0
}

// The configuration accessors below read only the snapshot copied when the
// manager was bound (runtimeCfg); an unbound or nil manager yields zero values.

func (o *OrderMgr) orderType() string {
	if o == nil {
		return ""
	}
	return o.runtimeCfg.orderType
}

func (o *OrderMgr) stopEnterBars() int {
	if o == nil {
		return 0
	}
	return o.runtimeCfg.stopEnterBars
}

func (o *OrderMgr) maxOpenOrders() int {
	if o == nil {
		return 0
	}
	if o.runtimeCfg.accountMaxOpenOrders > 0 {
		return o.runtimeCfg.accountMaxOpenOrders
	}
	return o.runtimeCfg.maxOpenOrders
}

func (o *OrderMgr) maxSimulOpen() int {
	if o == nil {
		return 0
	}
	return o.runtimeCfg.maxSimulOpen
}

func (o *OrderMgr) backtestNetCost() float64 {
	if o == nil {
		return 0
	}
	return o.runtimeCfg.backtestNetCost
}

func (o *OrderMgr) accountLeverage() float64 {
	if o == nil || o.runtimeCfg.accountLeverage == 0 {
		return 1 // An omitted leverage must not cause infinite margin requirements.
	}
	return o.runtimeCfg.accountLeverage
}

// priceNow is the time of the manager's clock, 0 without a clock.
func (o *OrderMgr) priceNow() int64 {
	if o != nil && o.clock != nil {
		return o.clock.TimeMS()
	}
	return 0
}

func (o *OrderMgr) priceSafeExp(sid int32, side string, expMS int64) float64 {
	if o != nil && o.prices != nil {
		return o.prices.GetPriceSafeExpAt(o.priceNow(), sid, side, expMS)
	}
	return -1
}

func (o *OrderMgr) priceExp(sid int32, side string, expMS int64) float64 {
	price := o.priceSafeExp(sid, side, expMS)
	if price < 0 {
		panic(fmt.Errorf("invalid symbol for price: %s", o.sidName(sid)))
	}
	return price
}

func (o *OrderMgr) lastBarPrice(sid int32) float64 {
	if o != nil && o.prices != nil {
		return o.prices.GetLastBarPriceAt(sid)
	}
	return -1
}

// lastBarTime is the time the last bar price of an instrument was registered (0 = never).
func (o *OrderMgr) lastBarTime(sid int32) int64 {
	if o != nil && o.prices != nil {
		return o.prices.GetLastBarTimeAt(sid)
	}
	return 0
}

// sidName is the symbol of an instrument id for messages ("sid N" when the catalog does not know it).
func (o *OrderMgr) sidName(sid int32) string {
	if o != nil && o.symbols != nil {
		if ins := o.symbols.BySID(sid); ins != nil {
			return ins.Symbol
		}
	}
	return fmt.Sprintf("sid %d", sid)
}

// market is the market that serves an instrument of this manager's runtime (nil = none).
func (o *OrderMgr) market(ins *orm.Instrument) *exg.MarketCtx {
	if o == nil {
		return nil
	}
	return instrumentMarket(o.symbols, o.markets, ins)
}

// exchangeFor is the venue whose instrument rules (fees, precision, limits, leverage) apply to an instrument:
// the venue of its market. nil when no market of the runtime serves it.
func (o *OrderMgr) exchangeFor(ins *orm.Instrument) banexg.BanExchange {
	return o.market(ins).PaperExchange()
}

// instrument returns the catalog instrument of an order (nil when the catalog does not know it).
func (o *OrderMgr) instrument(od *ormo.InOutOrder) *orm.Instrument {
	if o == nil || o.symbols == nil || od == nil {
		return nil
	}
	if od.Sid > 0 {
		if ins := o.symbols.BySID(int32(od.Sid)); ins != nil {
			return ins
		}
	}
	return nil
}

// marketTypeOf is the venue market type an instrument is traded as: the type of its market (a margin market
// trades spot instruments), else the type derived from the instrument itself.
func (o *OrderMgr) marketTypeOf(ins *orm.Instrument) string {
	if o == nil {
		return exg.MarketTypeOf(ins.Kind, ins.Inverse)
	}
	if market := instrumentMarket(o.symbols, o.markets, ins); market != nil && market.Type != "" {
		return market.Type
	}
	return exg.MarketTypeOf(ins.Kind, ins.Inverse)
}

// isContractOf reports whether positions of an instrument follow the contract model (margin, funding).
func (o *OrderMgr) isContractOf(ins *orm.Instrument) bool {
	return ins.IsContract() || banexg.IsContract(o.marketTypeOf(ins))
}

func (o *OrderMgr) isLive() bool {
	return o != nil && o.runtimeCore != nil && o.runtimeCore.LiveMode
}

func (o *OrderMgr) isEnvReal() bool {
	return o != nil && o.runtimeCore != nil && o.runtimeCore.EnvReal
}

func (o *OrderMgr) isBacktest() bool {
	return o != nil && o.runtimeCore != nil && o.runtimeCore.BackTestMode
}

func (o *OrderMgr) runMode() string {
	if o == nil || o.runtimeCore == nil {
		return ""
	}
	return o.runtimeCore.RunMode
}

func (o *OrderMgr) pairIsBanned(pair int32, nowMS int64) bool {
	if o == nil || o.runtimeCore == nil {
		return false
	}
	return o.runtimeCore.IsPairBanned(pair, nowMS)
}

func (o *OrderMgr) noEnterUntilFor(account string) (int64, bool) {
	if o == nil || o.runtimeCore == nil {
		return 0, false
	}
	return o.runtimeCore.NoEnterUntilFor(account)
}

func (o *OrderMgr) setNoEnterUntil(account string, untilMS int64) {
	if o != nil && o.runtimeCore != nil {
		o.runtimeCore.SetNoEnterUntil(account, untilMS)
	}
}

func (o *OrderMgr) checkWallets() bool {
	return o != nil && o.runtimeCore != nil && o.runtimeCore.ShouldCheckWallets()
}

func (o *OrderMgr) stopAll() func() {
	if o == nil || o.runtimeCore == nil {
		return nil
	}
	return o.runtimeCore.StopAll
}

func (o *OrderMgr) setBotRunning(running bool) {
	if o != nil && o.runtimeCore != nil {
		o.runtimeCore.SetBotRunning(running)
	}
}

func (o *OrderMgr) setExit(od *ormo.InOutOrder, exitAt int64, tag, orderType string, limit float64) {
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
		if o != nil && o.runtimeCore != nil {
			o.runtimeCore.AddSimOrder()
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

func (o *OrderMgr) inSimOrderMatch() bool {
	return o != nil && o.runtimeCore != nil && o.runtimeCore.InSimOrderMatch()
}

func (o *OrderMgr) canClose(od *ormo.InOutOrder) bool {
	if od == nil || od.ExitTag != "" {
		return false
	}
	if od.Timeframe == "ws" || o.inSimOrderMatch() {
		return true
	}
	matchTf := o.refineTimeFrame(od.Strategy, od.Timeframe)
	if matchTf == "" {
		matchTf = od.Timeframe
	}
	if ins := o.instrument(od); sessionCalendar(ins) != nil {
		return barsElapsed(ins, matchTf, od.RealEnterMS(), o.priceNow()) > 0.9
	}
	tfMSecs := int64(utils.TFToSecs(matchTf) * 1000)
	return float64(o.priceNow()-od.RealEnterMS()) > float64(tfMSecs)*0.9
}

// RecordFundingSeries records a non-warmup settled funding_rate event observed
// during backtest replay so OrderMgr can settle exact bilateral funding even
// when series events are fed directly without a backing database.
func (o *OrderMgr) RecordFundingSeries(sid int32, evt *orm.DataSeries) {
	if o == nil || !o.isBacktest() || evt == nil || evt.IsWarmUp || sid == 0 {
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
	if w := o.wallet; w != nil && w.ledger != nil {
		if li := w.ledger.insts[sid]; li != nil {
			w.ledger.ObserveFunding(li, atMS, rate)
		}
	}
}

func (o *OrderMgr) symbolFundingPoints(sid int32) ([]fundingRatePoint, bool) {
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
	repo := o.fundingRepo
	o.fundingMu.Unlock()

	if !loaded {
		var stored []fundingRatePoint
		if repo == nil && o.walletDeps.Storage != nil {
			repo = orm.NewSeriesRepo(o.walletDeps.Storage)
		}
		if repo != nil {
			if exs := o.symbols.BySID(sid); exs != nil && exs.ID > 0 {
				var startMS int64 = 0
				var endMS int64 = math.MaxInt64 / 2
				// settleEndMS is the last settlement a replay of this window may observe.
				var settleEndMS int64 = math.MaxInt64
				if cfg := o.walletDeps.ConfigView(); cfg != nil && cfg.TimeRange != nil {
					if cfg.TimeRange.StartMS > 8*3600*1000 {
						startMS = cfg.TimeRange.StartMS - 8*3600*1000
					}
					if cfg.TimeRange.EndMS > 0 {
						// Rows are selected by interval open time; their settlement (EndMS) is checked below.
						endMS, settleEndMS = cfg.TimeRange.EndMS, cfg.TimeRange.EndMS
					}
				}
				info := orm.NewFundingRateSeriesInfo(orm.DefaultFundingRateTF)
				if rows, qErr := repo.QuerySeriesRange(context.Background(), info, exs.ID, startMS, endMS, 0); qErr == nil && len(rows) > 0 {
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
	return execution.MergeFundingPoints(a, b)
}

// settleBacktestFunding settles bilateral perpetual funding over (enterMS, exitMS]
// when real funding_rate data is available for od.Symbol (long pays positive rate
// and receives negative rate; short receives positive rate and pays negative rate).
// When no funding_rate series exists for the symbol, it falls back to addApproxFundingWithMode.
func fundingApproxCost(notional, aprPct float64, holdMS int64) float64 {
	return execution.ApproxFundingCost(notional, aprPct, holdMS)
}

// localExit closes od in the records at price (a raw price; 0 = the latest known one). An order that never
// filled is cancelled; a filled one is closed through the account ledger, which books the trade and returns
// its quantity and fees. A ledger rejection (the position is not sellable now) is returned as an error
// carrying the typed code, with the order left open.
func (o *OrderMgr) localExit(od *ormo.InOutOrder, exitAt int64, tag string, price float64, msg, odType string) *errs.Error {
	if price == 0 {
		price = o.priceSafeExp(int32(od.Sid), "", com.Day10MSecs)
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
	filled := od.Enter.Filled > 0 && !o.isEnvReal()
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
	return od.Save()
}

func (o *OrderMgr) bindRuntimeDeps(deps RuntimeDeps) {
	o.runtimeCore = deps.Core
	if o.runtimeCore == nil {
		o.runtimeCore, _ = core.NewState(nil)
	}
	o.clock = deps.Clock
	o.markets = deps.Markets
	o.dump = deps.Dump
	o.symbols = deps.Symbols
	if deps.Market != nil {
		o.prices = deps.Market.Prices
	}
	if o.clock == nil {
		backtest := o.runtimeCore.BackTestMode
		o.clock = btime.NewClockState(backtest, nil)
	}
	if o.prices == nil {
		// A manager built without runtime prices owns them; their symbol parser is that of the only market.
		o.prices = com.NewPriceState()
	}
	deps.Core = o.runtimeCore
	deps.Clock = o.clock
	if deps.Orders != nil {
		deps.Orders.SetLive(o.runtimeCore.LiveMode)
	}
	if deps.Market == nil {
		deps.Market = &com.MarketState{Prices: o.prices}
	} else if deps.Market.Prices == nil {
		deps.Market.Prices = o.prices
	}
	o.walletDeps = deps
	o.runtimeCfg = makeRuntimeOrderConfig(deps, o.Account)
	if deps.Trading != nil {
		o.wallet = deps.Trading.Wallet(o.Account)
	} else if o.wallet == nil {
		// Without a runtime wallet registry the wallet belongs to this manager.
		o.wallet = newBanWallets(o.Account)
	}
	o.wallet.bindRuntimeDeps(deps)
}

func makeRuntimeOrderConfig(deps RuntimeDeps, account string) runtimeOrderConfig {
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
	result.legacyIntrabar = cfg.BTLegacyIntrabar
	result.slippageBps = cfg.BTSlippageBps
	result.gapBars = cfg.BTGapBars
	result.gapMinHours = cfg.BTGapMinHours
	result.delistPenaltyBps = cfg.BTDelistPenaltyBps
	result.fundingApr = cfg.BTFundingApr
	result.legacyApproxFunding = cfg.BTLegacyApproxFunding
	result.accountLeverage = cfg.Leverage
	if acc := cfg.Accounts[account]; acc != nil {
		if acc.Leverage > 0 {
			result.accountLeverage = acc.Leverage
		}
		if acc.MaxOpenOrders > 0 {
			result.accountMaxOpenOrders = acc.MaxOpenOrders
		}
	}
	return result
}

func (o *OrderMgr) orderState() *ormo.OrderState {
	if o == nil {
		return nil
	}
	return o.walletDeps.Orders
}

func (o *OrderMgr) fireOdChange(od *ormo.InOutOrder, evt int) {
	if o.signalLog != nil {
		o.signalLog.fill(o.Account, od, evt)
	}
	dashboardStreamFor(o.runtimeCore, o.Account).order(od, evt, "", true)
	if o.walletDeps.Strategies != nil {
		strat.FireOdChangeWithState(o.walletDeps.Strategies, o.Account, od, evt)
	}
}

// openOrders returns the open orders of the manager's runtime order state.
// Without an order state it returns an empty map with its own lock.
func (o *OrderMgr) openOrders() (map[int64]*ormo.InOutOrder, *deadlock.Mutex) {
	if state := o.orderState(); state != nil {
		return state.GetOpenODs(o.Account)
	}
	return map[int64]*ormo.InOutOrder{}, &deadlock.Mutex{}
}

// taskID is the task of the manager's runtime order state, 0 without one.
func (o *OrderMgr) taskID() int64 {
	if state := o.orderState(); state != nil {
		return state.GetTaskID(o.Account)
	}
	return 0
}

// orderInstrument returns the instrument of an order through the manager-owned symbol catalog.
func (o *OrderMgr) orderInstrument(od *ormo.InOutOrder) (*orm.Instrument, *errs.Error) {
	if o == nil || o.symbols == nil {
		return nil, errs.NewMsg(core.ErrInvalidSymbol, "runtime symbol state is required")
	}
	if ins := o.symbols.BySID(int32(od.Sid)); ins != nil {
		return ins, nil
	}
	return nil, errs.NewMsg(core.ErrInvalidSymbol, "instrument %d (%s) not found in runtime symbol state", od.Sid, od.Symbol)
}

// walletsForOrder returns the runtime wallet of the manager's account. A
// manager without a runtime wallet registry owns its wallet.
func (o *OrderMgr) walletsForOrder() *BanWallets {
	if o == nil {
		return nil
	}
	if o.wallet == nil {
		if o.walletDeps.Trading != nil {
			o.wallet = o.walletDeps.Trading.Wallet(o.Account)
		} else {
			o.wallet = newBanWallets(o.Account)
		}
		o.wallet.bindRuntimeDeps(o.walletDeps)
	}
	return o.wallet
}

func (o *OrderMgr) executionDeps() *RuntimeDeps {
	return &o.walletDeps
}

func (o *OrderMgr) refineTimeFrame(strategy, timeframe string) string {
	if o != nil && o.walletDeps.Strategies != nil {
		return o.walletDeps.Strategies.RefineTimeFrame(strategy, timeframe)
	}
	return timeframe
}

func seriesEndMSForMatch(evt *orm.DataSeries) int64 {
	if evt == nil {
		return 0
	}
	if evt.EndMS > evt.TimeMS {
		return evt.EndMS
	}
	if evt.TimeFrame != "" {
		tfMS := int64(utils.TFToSecs(evt.TimeFrame)) * 1000
		if cal := sessionCalendar(evt.Ins); cal != nil {
			return cal.BarEnd(tfMS, evt.TimeMS)
		}
		return evt.TimeMS + tfMS
	}
	return evt.TimeMS
}

func (o *OrderMgr) recordSeriesObserved(sid int32, tf string, endMS int64) {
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

func (o *OrderMgr) lastObservedSeriesEndMS(sid int32, tf string) int64 {
	if o == nil || sid == 0 || tf == "" {
		return 0
	}
	key := observedSeriesKey{sid, tf}
	o.seenSeriesMu.RLock()
	endMS := o.seenSeriesEndMS[key]
	o.seenSeriesMu.RUnlock()
	return endMS
}

// effectiveMatchTimeFrame resolves the sub-bar matching timeframe for od, gracefully
// degrading to od.Timeframe on a coarse bar in backtests ONLY when no finer refine_tf
// sub-bar was delivered inside (evt.TimeMS, evtEndMS] (e.g. synthetic coarse-only tests).
func (o *OrderMgr) effectiveMatchTimeFrame(od *ormo.InOutOrder, evt *orm.DataSeries) string {
	if od == nil {
		return ""
	}
	matchTf := o.refineTimeFrame(od.Strategy, od.Timeframe)
	if matchTf == "" {
		matchTf = od.Timeframe
	}
	if evt == nil || matchTf == od.Timeframe || evt.TimeFrame == matchTf {
		return matchTf
	}
	if evt.TimeFrame == od.Timeframe && o.isBacktest() {
		subSecs := utils.TFToSecs(matchTf)
		mainSecs := utils.TFToSecs(od.Timeframe)
		if subSecs > 0 && subSecs < mainSecs && o.lastObservedSeriesEndMS(int32(od.Sid), matchTf) <= seriesBarOpenMS(evt) {
			return od.Timeframe
		}
	}
	return matchTf
}

func (o *OrderMgr) syncJobOrders(job *strat.StratJob) {
	if o == nil || job == nil {
		return
	}
	openOds, lock := o.openOrders()
	lock.Lock()
	curOrders := o.cachedOpenOrders(openOds)
	lock.Unlock()
	pending := job.PendingEntryCount()
	job.UpdateOrders(curOrders)
	if pending > 0 {
		job.AddOrderCount(pending)
	}
}

func (o *OrderMgr) ensureLatestPrice(ins *orm.Instrument) *errs.Error {
	if o == nil || o.prices == nil {
		return errs.NewMsg(core.ErrExgNotInit, "runtime prices are required for %s", ins.Symbol)
	}
	if o.priceSafeExp(ins.ID, "", com.PriceExpireMS) > 0 {
		return nil
	}
	return o.prices.RefreshLatestPriceAt(o.priceNow(), o.market(ins).DataExchange(), o.symbols, ins)
}

func (o *OrderMgr) legacyIntrabarEnabled() bool {
	return o != nil && o.isBacktest() && o.runtimeCfg.legacyIntrabar
}

// GetOdMgrWithState resolves an account manager from an explicit runtime
// registry.
func GetOdMgrWithState(state *TradingState, account string) IOrderMgr {
	if state == nil {
		return nil
	}
	return state.OrderManager(account)
}

func GetAllOdMgrWithState(state *TradingState) map[string]IOrderMgr {
	if state == nil {
		return nil
	}
	return state.OrderManagersSnapshot()
}

// CleanUpOdMgrWithState closes only managers owned by an explicit runtime.
func CleanUpOdMgrWithState(state *TradingState) *errs.Error {
	if state == nil {
		return nil
	}
	managers := state.OrderManagersSnapshot()
	accounts := slices.Sorted(maps.Keys(managers))
	var firstErr *errs.Error
	for _, account := range accounts {
		manager := managers[account]
		if manager == nil {
			continue
		}
		if currentErr := manager.CleanUp(); currentErr != nil {
			if firstErr == nil {
				firstErr = currentErr
			} else {
				log.Error("clean runtime odMgr fail", zap.String("acc", account), zap.Error(currentErr))
			}
		}
	}
	return firstErr
}

func (o *OrderMgr) allowOrderEnter(exs *orm.Instrument, tf string, enters []*strat.EnterReq) ([]*strat.EnterReq, map[string]int) {
	return o.allowOrderEnterObserved(exs, tf, enters, nil)
}

func (o *OrderMgr) allowOrderEnterObserved(exs *orm.Instrument, tf string, enters []*strat.EnterReq, reject func(*strat.EnterReq, string)) ([]*strat.EnterReq, map[string]int) {
	openOds, lock := o.openOrders()
	lock.Lock()
	openNum := len(openOds)
	stratOdNum := make(map[string]int)
	for _, od := range openOds {
		stratOdNum[od.Strategy]++
	}
	lock.Unlock()
	return o.allowOrderEnterWithCounts(exs, tf, enters, openNum, stratOdNum, nil, 0, reject)
}

func rejectEntries(reject func(*strat.EnterReq, string), entries []*strat.EnterReq, reason string) {
	if reject != nil {
		for _, req := range entries {
			reject(req, reason)
		}
	}
}

// allowOrderEnterWithCounts shares the admission rules with the account-owned
// bridge. That path supplies committed counts instead of a Runtime projection.
func (o *OrderMgr) allowOrderEnterWithCounts(exs *orm.Instrument, tf string, enters []*strat.EnterReq, openNum int, stratOdNum map[string]int, policies map[string]*config.RunPolicyConfig, barStopMS int64, reject func(*strat.EnterReq, string)) ([]*strat.EnterReq, map[string]int) {
	curMS := o.priceNow()
	rawNum := len(enters)
	if o.pairIsBanned(exs.ID, curMS) {
		rejectEntries(reject, enters, "pair_banned")
		return nil, map[string]int{"BanPair": rawNum}
	}
	if o.runMode() == core.RunModeOther {
		rejectEntries(reject, enters, "no_order_mode")
		// Does not involve order mode, prohibit opening orders
		// 不涉及订单模式，禁止开单
		return nil, map[string]int{"NoOrderMode": rawNum}
	}
	pairZapField := zap.String("pair", exs.Symbol)
	stopUntil, _ := o.noEnterUntilFor(o.Account)
	if curMS < stopUntil {
		rejectEntries(reject, enters, "account_entry_disabled")
		if o.isLive() {
			o.Logger().Warn("any enter forbid", pairZapField)
		}
		o.addAccFailOpens(strat.FailOpenNoEntry, len(enters))
		return nil, map[string]int{"AccNoEntry": rawNum}
	}
	if barStopMS == 0 {
		barStopMS = barRoundMS(exs, tf, curMS)
	}
	if o.BarMS < barStopMS {
		o.BarMS = barStopMS
		o.simulOpen = 0
		o.simulOpenSt = make(map[string]int)
	}
	maxOpenNum := o.maxOpenOrders()
	orgNum := len(enters)
	allowed := o.checkOrderNum(enters, openNum, maxOpenNum, "max_open_orders")
	if reject != nil {
		rejectEntries(reject, enters[len(allowed):], "max_open_orders")
	}
	enters = allowed
	if maxSimulOpen := o.maxSimulOpen(); len(enters) > 0 && maxSimulOpen > 0 {
		allowed = o.checkOrderNum(enters, o.simulOpen, maxSimulOpen, "max_simul_open")
		if reject != nil {
			rejectEntries(reject, enters[len(allowed):], "max_simul_open")
		}
		enters = allowed
	}
	if orgNum > len(enters) {
		o.addAccFailOpens(strat.FailOpenNumLimit, orgNum-len(enters))
	}
	if len(enters) == 0 {
		return nil, map[string]int{"OpenTooMuch": rawNum}
	}
	numCut := rawNum - len(enters)
	tagMap := map[string]int{}
	if numCut > 0 {
		tagMap["OpenTooMuch"] = numCut
	}
	// Check whether the maximum number of orders opened by the strategy is exceeded
	// 检查是否超出策略最大开单数量
	skipNum := 0
	res := make([]*strat.EnterReq, 0, len(enters))
	for _, req := range enters {
		num, _ := stratOdNum[req.StratName]
		simulNum, _ := o.simulOpenSt[req.StratName]
		// Runtime-owned strategy registries do not necessarily populate the
		// legacy global PairStrats map. Missing metadata must not turn an
		// otherwise valid request into a nil-pointer panic; common account and
		// strategy-name limits above still apply.
		var pol *config.RunPolicyConfig
		var stgy *strat.TradeStrat
		if o.walletDeps.Strategies != nil {
			stgy = o.walletDeps.Strategies.Get(exs.ID, req.StratName)
		}
		if stgy != nil {
			pol = stgy.Policy
		}
		if declared := policies[req.StratName]; declared != nil {
			pol = declared
		}
		if pol != nil {
			if pol.MaxOpen > 0 && num >= pol.MaxOpen {
				if reject != nil {
					reject(req, "strategy_max_open")
				}
				skipNum += 1
				continue
			}
			if pol.MaxSimulOpen > 0 && simulNum >= pol.MaxSimulOpen {
				if reject != nil {
					reject(req, "strategy_max_simul_open")
				}
				skipNum += 1
				continue
			}
		}
		stratOdNum[req.StratName] = num + 1
		o.simulOpenSt[req.StratName] = simulNum + 1
		o.simulOpen += 1
		res = append(res, req)
	}
	if skipNum > 0 {
		o.addAccFailOpens(strat.FailOpenNumLimitPol, skipNum)
	}
	numCut = rawNum - len(enters)
	if numCut > 0 {
		tagMap["OpenTooMuch"] = numCut
	}
	return res, tagMap
}

func (o *OrderMgr) addAccFailOpens(tag string, num int) {
	if num <= 0 {
		return
	}
	if o != nil && o.walletDeps.Strategies != nil {
		o.walletDeps.Strategies.AddAccFailOpens(o.Account, tag, num)
	}
}

func (o *OrderMgr) checkOrderNum(enters []*strat.EnterReq, oldNum, maxNum int, tag string) []*strat.EnterReq {
	return checkOrderNumWithLive(enters, oldNum, maxNum, tag, o.isLive())
}

func checkOrderNumWithLive(enters []*strat.EnterReq, oldNum, maxNum int, tag string, live bool) []*strat.EnterReq {
	cutNum := oldNum + len(enters) - maxNum
	if maxNum > 0 && cutNum > 0 {
		if maxNum > oldNum {
			enters = enters[:maxNum-oldNum]
			if live {
				log.Warn("cut enters by", zap.String("tag", tag),
					zap.Int("left", len(enters)), zap.Int("cut", cutNum))
			}
		} else {
			enters = nil
			if live {
				log.Warn("skip enters by", zap.String("tag", tag), zap.Int("cut", cutNum))
			}
		}
	}
	return enters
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
func (o *OrderMgr) ProcessOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	if job == nil || !job.BeginOrderProcessing() {
		return nil, nil, nil
	}
	finished := false
	defer func() {
		if !finished {
			// Error paths leave the active drain so a later caller can retry. The
			// normal empty-queue path uses finishOrderProcessing below, which
			// atomically closes the producer hand-off race.
			job.EndOrderProcessing()
		}
	}()
	var entOrders, extOrders []*ormo.InOutOrder
	// orders live on actual contracts: the one in effect for a job on a continuous instrument
	exs := job.Mapped()
	exitPairs := ""
	if job.Continuous() {
		exitPairs = strings.Join(job.ContractSymbols(), ",")
	}
	for {
		enters, exits := job.DrainOrderRequests()
		if exs == nil && (len(enters) > 0 || len(exits) > 0) {
			// a continuous instrument without a contract in effect cannot trade; requests are dropped
			return entOrders, extOrders, errs.NewMsg(core.ErrInvalidSymbol, "continuous instrument %s has no contract in effect", job.Ins.Symbol)
		}
		if len(enters) == 0 && len(exits) == 0 {
			if job.FinishOrderProcessing() {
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
			logRejected := o.isLive()
			for _, req := range enters {
				logRejected = logRejected || req.Log
			}
			var reasons map[string]int
			enters, reasons = o.allowOrderEnterObserved(exs, job.TimeFrame, enters, reject)
			if logRejected && len(enters) < rawNum {
				o.Logger().Warn("skip enters by allowOrderEnter", zap.Any("tags", reasons))
			}
			for _, ent := range enters {
				if exs != job.Ins {
					ent.SignalSid = job.Ins.ID
				}
				iorder, err := o.enterOrder(exs, job.TimeFrame, ent, false)
				if signalLog != nil {
					reason := ""
					if err != nil {
						reason = err.Short()
					}
					signalLog.entry(signal, ent, iorder, reason)
				}
				if err != nil {
					return entOrders, extOrders, err
				}
				batchEntOrders = append(batchEntOrders, iorder)
				entOrders = append(entOrders, iorder)
			}
		}
		if len(exits) > 0 {
			for _, exit := range exits {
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

func (o *LocalOrderMgr) EditOrder(od *ormo.InOutOrder, action string) {

}

func (o *OrderMgr) RelayOrders(orders []*ormo.InOutOrder) *errs.Error {
	taskId := o.taskID()
	for _, odr := range orders {
		exs, resolveErr := o.orderInstrument(odr)
		if resolveErr != nil || exs == nil {
			return errs.NewMsg(errs.CodeSymbolInvalid, "%s not found", odr.Symbol)
		}
		price := o.priceExp(exs.ID, odr.Enter.Side, com.Day10MSecs)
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
		if state := o.orderState(); state != nil {
			od.BindState(state)
		}
		if odr.Exit != nil && odr.Exit.Filled > 0 {
			od.Enter.Amount -= odr.Exit.Filled
			od.QuoteCost = od.Enter.Price * od.Enter.Amount
		}
		if len(odr.Info) > 0 {
			maps.Copy(od.Info, odr.Info)
		}
		err := od.Save()
		if err == nil {
			if o.afterEnter != nil {
				err = o.afterEnter(od)
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (o *OrderMgr) EnterOrder(exs *orm.Instrument, tf string, req *strat.EnterReq) (*ormo.InOutOrder, *errs.Error) {
	return o.enterOrder(exs, tf, req, true)
}

func (o *OrderMgr) enterOrder(exs *orm.Instrument, tf string, req *strat.EnterReq, doCheck bool) (*ormo.InOutOrder, *errs.Error) {
	// what the instrument allows comes from its rule set: short selling, and whether leverage applies at all
	// (a fully paid instrument has none)
	adjustable := exs.Kind != orm.KindSpot // without a rule set: contracts have adjustable leverage
	if o.symbols != nil {
		if rs, rErr := o.symbols.RuleSet(exs.ID); rErr == nil && rs != nil {
			adjustable = rs.Margin().Mode == "leverage"
			if req.Short {
				if why := rs.CanOpen(rule.Sell); why == rule.NoShort {
					o.reportRequestRejection(exs, tf, req, why.String(), "")
					return nil, errs.NewMsg(core.ErrRunTime, "short order rejected for %s: %s", exs.Symbol, why.String())
				}
			}
		}
	}
	isSpot := !adjustable // leverage is the caller's choice only where the rule set has an adjustable one
	if doCheck {
		enters, reasons := o.allowOrderEnter(exs, tf, []*strat.EnterReq{req})
		if len(enters) == 0 {
			o.Logger().Warn("skip enter by allowOrderEnter", zap.Any("reasons", reasons))
			return nil, nil
		}
	}
	if isSpot {
		req.Leverage = 1 // ignored where the rule set has no adjustable leverage
	}
	if req.Leverage == 0 {
		req.Leverage = 1
		if !isSpot {
			exchange := o.exchangeFor(exs)
			if exchange != nil {
				exInfo := exchange.Info()
				if exInfo != nil && exInfo.FixedLvg {
					req.Leverage, _ = exchange.GetLeverage(exs.Symbol, 0, o.Account)
				} else {
					req.Leverage = o.accountLeverage()
				}
			}
		}
	}
	stgVer := 0
	if o.walletDeps.Strategies != nil {
		stgVer, _ = o.walletDeps.Strategies.Version(req.StratName)
	}
	odSide := banexg.OdSideBuy
	if req.Short {
		odSide = banexg.OdSideSell
	}
	if o.isLive() {
		err := o.ensureLatestPrice(exs)
		if err != nil {
			return nil, err
		}
	}
	price := o.priceSafeExp(exs.ID, odSide, com.PriceExpireMS)
	if price < 0 {
		return nil, errs.NewMsg(errs.CodeRunTime, "no valid price: %v", exs.Symbol)
	}
	legacyIntrabar := o.legacyIntrabarEnabled()
	if legacyEntryStopAlreadyCrossedWith(req.Short, req.Stop, price, legacyIntrabar) {
		req.Stop = 0
	}
	enterPrice := entryInitPriceWith(req.Short, req.Stop, req.Limit, price, legacyIntrabar)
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
	if state := o.orderState(); state != nil {
		od.BindState(state)
	}
	if req.Limit > 0 && req.OrderType == core.OrderTypeEmpty {
		od.Enter.OrderType = banexg.OdTypeLimit
	}
	if od.Enter.OrderType == "" {
		od.Enter.OrderType = o.orderType()
	}
	if req.Limit > 0 {
		if req.Stop == 0 {
			od.InitPrice = req.Limit
		}
		if req.StopBars == 0 {
			req.StopBars = o.stopEnterBars()
		}
		if req.StopBars > 0 {
			stopAfter := barsAheadEndMS(exs, od.Timeframe, o.priceNow(), req.StopBars)
			od.SetInfo(ormo.OdInfoStopAfter, stopAfter)
			od.SetInfo(ormo.OdInfoStopBars, req.StopBars)
		}
	}
	if req.OCOGroup != "" {
		od.SetInfo(ormo.OdInfoOCOGroup, req.OCOGroup)
	}
	if req.SignalSid > 0 && o.symbols != nil {
		// the order lives on this contract; the continuous instrument that signalled it owns it
		if sig := o.symbols.BySID(req.SignalSid); sig != nil {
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
	if req.StopLoss > 0 {
		err := od.SetExitTrigger(ormo.OdInfoStopLoss, &ormo.ExitTrigger{
			Price: req.StopLoss,
			Limit: req.StopLossLimit,
			Rate:  req.StopLossRate,
			Tag:   req.StopLossTag,
		}, enterPrice)
		if err != nil {
			return od, err
		}
	}
	if len(req.TakeProfits) > 0 {
		rungs := make([]*ormo.TPLadderRung, len(req.TakeProfits))
		for idx, tp := range req.TakeProfits {
			exitRate := tp.ExitRate
			if exitRate == 0 && len(req.TakeProfits) == 1 {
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
		od.SetTakeProfits(rungs)
	} else if req.TakeProfit > 0 {
		err := od.SetExitTrigger(ormo.OdInfoTakeProfit, &ormo.ExitTrigger{
			Price: req.TakeProfit,
			Limit: req.TakeProfitLimit,
			Rate:  req.TakeProfitRate,
			Tag:   req.TakeProfitTag,
		}, enterPrice)
		if err != nil {
			return od, err
		}
	}
	if req.ClientID != "" {
		od.SetInfo(ormo.OdInfoClientID, req.ClientID)
	}
	if len(req.Infos) > 0 {
		for k, v := range req.Infos {
			od.SetInfo(k, v)
		}
	}
	err := od.Save()
	if err != nil {
		return od, err
	}
	dashboardStreamFor(o.runtimeCore, o.Account).order(od, strat.OdChgEnter, "", false)
	if o.afterEnter != nil {
		err = o.afterEnter(od)
	}
	return od, err
}

func legacyEntryStopAlreadyCrossedWith(short bool, stop, price float64, legacyIntrabar bool) bool {
	if !legacyIntrabar || stop <= 0 {
		return false
	}
	if short {
		return price <= stop
	}
	return price > stop
}

func entryInitPriceWith(short bool, stop, limit, price float64, legacyIntrabar bool) float64 {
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

func (o *OrderMgr) ExitOpenOrders(pairs string, req *strat.ExitReq) ([]*ormo.InOutOrder, *errs.Error) {
	// Filter matching orders 筛选匹配的订单
	var matches []*ormo.InOutOrder
	openOds, lock := o.openOrders()
	if req.OrderID > 0 {
		// Specify the exact order ID to exit 精确指定退出的订单ID
		lock.Lock()
		od, ok := openOds[req.OrderID]
		lock.Unlock()
		if !ok {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "req orderId not found: %d", req.OrderID)
		}
		req.Force = true
		matches = append(matches, od)
	} else {
		parts := strings.Split(pairs, ",")
		pairMap := make(map[string]bool)
		for _, p := range parts {
			if p == "" {
				continue
			}
			pairMap[p] = true
		}
		dirtBoth := req.Dirt == core.OdDirtBoth
		isShort := req.Dirt == core.OdDirtShort
		lock.Lock()
		for _, od := range openOds {
			if req.StratName != "" && od.Strategy != req.StratName {
				continue
			}
			if req.SignalSid > 0 && od.SignalSid() != req.SignalSid {
				continue
			}
			if len(pairMap) > 0 {
				if _, ok := pairMap[od.Symbol]; !ok {
					continue
				}
			}
			if !dirtBoth && isShort != od.Short {
				continue
			}
			if req.EnterTag != "" && od.EnterTag != req.EnterTag {
				continue
			}
			if od.ExitTag != "" || (od.Exit != nil && od.Exit.Amount > 0) {
				// Order Exited 订单已退出
				continue
			}
			// A split can leave a floating point remainder between Amount and Filled: compare with AmtDust.
			if req.UnFillOnly && od.Enter.Filled > 0 && od.Enter.Amount-od.Enter.Filled <= core.AmtDust {
				continue
			}
			if req.FilledOnly && od.Enter.Filled < core.AmtDust {
				continue
			}
			matches = append(matches, od)
		}
		lock.Unlock()
	}
	if len(matches) == 0 {
		if o.isLive() {
			fields := req.GetZapFields(nil, zap.String("acc", o.Account), zap.String("pair", pairs),
				zap.Int("all", len(openOds)))
			o.Logger().Warn("no match orders to exit", fields...)
		}
		return nil, nil
	}
	var exitAmount float64
	useRate := req.ExitRate > 0 && req.ExitRate < 1
	if useRate || req.Amount <= 0 {
		// Calculate the amount to withdraw 计算要退出的数量
		// (summed in order-id order: the open orders come from a map, and the sum decides lot rounding)
		sortOrdersByID(matches)
		allAmount := float64(0)
		for _, od := range matches {
			allAmount += od.Enter.Amount
			if od.Exit != nil {
				allAmount -= od.Exit.Amount
			}
		}
		exitAmount = allAmount
		if useRate {
			exitAmount = allAmount * req.ExitRate
		}
	} else {
		exitAmount = req.Amount
	}
	isTakeProfit := false
	if req.Limit > 0 && core.IsLimitOrder(req.OrderType) {
		sid := matches[0].Sid
		for _, od := range matches[1:] {
			if od.Sid != sid {
				return nil, errs.NewMsg(errs.CodeParamInvalid, "ExitReq.Limit invalid for multi pairs")
			}
		}
		odSide := ""
		if req.Dirt == core.OdDirtLong {
			odSide = banexg.OdSideSell
		} else if req.Dirt == core.OdDirtShort {
			odSide = banexg.OdSideBuy
		}
		price := o.priceExp(int32(sid), odSide, com.Day10MSecs)
		if price > 0 && (req.Limit-price)*float64(req.Dirt) > 0 {
			isTakeProfit = true
		}
	}
	slices.SortFunc(matches, func(a, b *ormo.InOutOrder) int {
		return compareExitOpenOrders(a, b, isTakeProfit || req.FilledOnly)
	})
	var result []*ormo.InOutOrder
	var part *ormo.InOutOrder
	var err *errs.Error
	for i, od := range matches {
		if !req.Force && !o.canClose(od) {
			continue
		}
		dust := od.Enter.Amount * 0.01
		if exitAmount < dust {
			if isTakeProfit {
				// reset TakeProfit for remaining orders
				// 剩余订单重置TakeProfit
				for _, odr := range matches[i:] {
					err = odr.SetTakeProfit(nil)
					if err != nil {
						return result, err
					}
					_, err = o.postOrderExit(odr)
					if err != nil {
						return result, err
					}
				}
			}
			break
		}
		if req.FilledOnly && od.Enter.Amount-od.Enter.Filled > core.AmtDust {
			// Only exit the entered orders, the current order is partially entered and divided into sub-orders
			// 只退出已入场的订单，当前订单部分入场，切分成子订单
			cutAmt := min(exitAmount, od.Enter.Filled)
			part = od.CutPart(cutAmt, 0)
			err = od.Save()
			if err != nil {
				return result, err
			}
			od = part
		}
		q := req.Clone()
		q.ExitRate = min(1, exitAmount/od.Enter.Amount)
		if isTakeProfit && od.Status >= ormo.InOutStatusPartEnter {
			err = od.SetTakeProfit(&ormo.ExitTrigger{
				Price: q.Limit,
				Limit: q.Limit,
				Rate:  q.ExitRate,
				Tag:   q.Tag,
			})
			if err != nil {
				return result, err
			}
			part, err = o.postOrderExit(od)
		} else {
			part, err = o.exitOrder(od, q)
		}
		if err != nil {
			return result, err
		}
		if part != nil {
			exitAmount -= part.Enter.Amount * q.ExitRate
			result = append(result, part)
		}
	}
	return result, nil
}

func compareExitOpenOrders(a, b *ormo.InOutOrder, preferFilled bool) int {
	fillA := a.Enter.Filled * a.InitPrice
	fillB := b.Enter.Filled * b.InitPrice
	fillChg := cmp.Compare(math.Round(fillA*100), math.Round(fillB*100))
	// For profit taking or filled only, descending order by filled amount.
	// 对于止盈或退出已入场的，优先按已入场金额降序
	if preferFilled && fillChg != 0 {
		// 止盈单，优先按入场金额倒序
		return -fillChg
	}
	costA := a.Enter.Amount * a.InitPrice
	unfillA := costA - fillA
	costB := b.Enter.Amount * b.InitPrice
	unfillB := costB - fillB
	// First, in descending order by unsold amount. 首先按未成交金额倒序
	res := cmp.Compare(math.Round(unfillB*100), math.Round(unfillA*100))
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

func (o *OrderMgr) ExitOrder(od *ormo.InOutOrder, req *strat.ExitReq) (*ormo.InOutOrder, *errs.Error) {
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
		price := o.priceExp(int32(od.Sid), odSide, com.Day10MSecs)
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

func (o *OrderMgr) exitOrder(od *ormo.InOutOrder, req *strat.ExitReq) (*ormo.InOutOrder, *errs.Error) {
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
		err := od.Save()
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
	return o.postOrderExit(od)
}

func (o *OrderMgr) postOrderExit(od *ormo.InOutOrder) (*ormo.InOutOrder, *errs.Error) {
	err := od.Save()
	if err != nil {
		return od, err
	}
	dashboardStreamFor(o.runtimeCore, o.Account).order(od, strat.OdChgExit, "", false)
	if o.afterExit != nil {
		err = o.afterExit(od)
	}
	return od, err
}

/*
UpdateByDataSeries
Use the price to update the profit of the order, etc. It may trigger a margin call
使用价格更新订单的利润等。可能会触发爆仓
*/
func (o *OrderMgr) UpdateByDataSeries(allOpens []*ormo.InOutOrder, evt *orm.DataSeries) *errs.Error {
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
		matchTf := o.effectiveMatchTimeFrame(od, evt)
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
func (o *OrderMgr) CutOrder(od *ormo.InOutOrder, enterRate, exitRate float64) *ormo.InOutOrder {
	amount := od.Enter.Amount * enterRate
	if w := o.wallet; w != nil && w.ledger != nil && od.Enter.Filled > 0 {
		if li := w.ledger.insts[int32(od.Sid)]; li != nil && li.step > 0 {
			steps := math.Floor(amount/li.step + 0.5 - 1e-6)
			if steps < 1 {
				return nil
			}
			amount = li.inst.Quantity(int64(steps))
			if amount > od.Enter.Filled-li.step*0.5 {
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
func (o *OrderMgr) finishOrder(od *ormo.InOutOrder) *errs.Error {
	od.UpdateProfits(0)
	err := od.Save()
	if o != nil {
		account := o.walletDeps.DefaultAccount
		if account == "" && o.runtimeCore != nil && !o.runtimeCore.EnvReal {
			account = o.Account
		}
		if account == "" {
			account = o.Account
		}
		if o.walletDeps.Strategies != nil && o.runtimeCore != nil && o.orderState() != nil && o.Account == account {
			if cfg := o.walletDeps.Strategies.GetStratPerf(int32(od.Sid), od.Strategy); cfg != nil && cfg.Enable {
				if err2 := strat.CalcJobScoresWithState(o.walletDeps.Strategies, o.runtimeCore, o.orderState(), account,
					int32(od.Sid), od.Timeframe, od.Strategy); err2 != nil {
					o.Logger().Error("calc job performance fail", zap.Error(err2),
						zap.Strings("job", []string{od.Symbol, od.Timeframe, od.Strategy}))
				}
			}
		}
	}
	return err
}

func (o *OrderMgr) CleanUp() *errs.Error {
	return nil
}
