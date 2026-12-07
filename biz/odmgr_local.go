package biz

import (
	"maps"
	"math"
	"sort"
	"strings"
	"sync"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/com"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

type LocalOrderMgr struct {
	OrderMgr
	showLog      bool
	zeroAmts     map[string]int
	stopBacktest func()
	simMu        sync.Mutex
	// settleCodes caches the settlement coin per symbol (see settleCodeOf); the simulated manager runs single-threaded under simMu.
	settleCodes map[string]string
	// 066: simulated time of the last in-run delist sweep
	lastDelistSweepMS int64
}

type FnOdCb = func(od *ormo.InOutOrder, isEnter bool)

// Deprecated: package-global facade; use InitLocalOrderMgrWithRuntimeDeps.
func InitLocalOrderMgr(callBack FnOdCb, showLog bool, stops ...func()) {
	InitLocalOrderMgrWithPriceState(callBack, showLog, nil, nil, stops...)
}

// InitLocalOrderMgrWithPriceState binds order matching to a Runtime-owned
// price and clock state. A nil price state keeps the legacy facade behavior.
func InitLocalOrderMgrWithPriceState(callBack FnOdCb, showLog bool, prices *com.PriceState, clock *btime.ClockState, stops ...func()) {
	initLocalOrderMgr(nil, callBack, showLog, prices, clock, stops...)
}

// InitLocalOrderMgrWithRuntimeDeps binds order matching and wallet symbol
// accounting to one explicit Runtime. The legacy initializer remains the
// compatibility path for callers that still use package state.
func InitLocalOrderMgrWithRuntimeDeps(deps RuntimeDeps, callBack FnOdCb, showLog bool, stops ...func()) {
	if deps.HubOrderBridge != nil {
		initHubOrderMgr(deps, callBack)
		return
	}
	if deps.SharedExecution != nil {
		initSharedOrderMgr(deps, callBack)
		return
	}
	requireRuntimeDeps(deps)
	initLocalOrderMgr(&deps, callBack, showLog, nil, nil, stops...)
}

func initLocalOrderMgr(deps *RuntimeDeps, callBack FnOdCb, showLog bool, prices *com.PriceState, clock *btime.ClockState, stops ...func()) {
	var stopBacktest func()
	if deps == nil {
		stopBacktest = core.StopAll
	}
	if deps != nil {
		requireRuntimeDeps(*deps)
	}
	if deps != nil && deps.Core != nil {
		stopBacktest = deps.Core.StopAll
	}
	if len(stops) > 0 {
		stopBacktest = stops[0]
	}
	if deps != nil {
		for account, cfg := range executionAccountConfigs(deps) {
			if cfg == nil || cfg.NoTrade {
				continue
			}
			manager := deps.Trading.OrderManager(account)
			if manager == nil {
				odMgr := &LocalOrderMgr{
					OrderMgr: OrderMgr{
						callBack: callBack,
						prices:   prices,
						clock:    clock,
						Account:  account,
					},
					showLog:      showLog,
					zeroAmts:     make(map[string]int),
					stopBacktest: stopBacktest,
				}
				odMgr.bindRuntimeDeps(*deps)
				odMgr.afterEnter = makeLocalAfterEnter(odMgr)
				deps.Trading.SetOrderManager(account, odMgr)
				continue
			}
			if odMgr, ok := manager.(*LocalOrderMgr); ok {
				odMgr.bindRuntimeDeps(*deps)
				odMgr.callBack = callBack
				odMgr.stopBacktest = stopBacktest
			}
		}
		return
	}
	managers := accOdMgrs
	accounts := executionAccountConfigs(deps)
	for account, cfg := range accounts {
		if cfg == nil || cfg.NoTrade {
			continue
		}
		_, ok := managers[account]
		if !ok {
			odMgr := &LocalOrderMgr{
				OrderMgr: OrderMgr{
					callBack: callBack,
					prices:   prices,
					clock:    clock,
					Account:  account,
				},
				showLog:      showLog,
				zeroAmts:     make(map[string]int),
				stopBacktest: stopBacktest,
			}
			if deps != nil {
				odMgr.bindRuntimeDeps(*deps)
			}
			odMgr.afterEnter = makeLocalAfterEnter(odMgr)
			managers[account] = odMgr
		} else if odMgr, ok := managers[account].(*LocalOrderMgr); ok {
			if deps != nil {
				odMgr.bindRuntimeDeps(*deps)
			} else {
				odMgr.prices = prices
				odMgr.clock = clock
			}
			odMgr.callBack = callBack
			odMgr.stopBacktest = stopBacktest
		}
	}
}

func (o *LocalOrderMgr) ProcessOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	if o.isBacktest() {
		o.simMu.Lock()
		defer o.simMu.Unlock()
	}
	return o.OrderMgr.ProcessOrders(job)
}

func (o *LocalOrderMgr) UpdateByDataSeries(allOpens []*ormo.InOutOrder, evt *orm.DataSeries) *errs.Error {
	if o.isEnvReal() || o.isLive() || evt == nil {
		return nil
	}
	symbol := evt.Symbol()
	if !evt.IsWarmUp {
		o.recordSeriesObserved(symbol, evt.TimeFrame, seriesEndMSForMatch(evt))
	}
	if len(allOpens) == 0 {
		return nil
	}
	// Simulate order entry and exit, which are usually executed at the beginning of the bar
	// 模拟订单入场出场，入场出场一般在bar开始时执行
	var curOrders []*ormo.InOutOrder
	var curMap = make(map[int64]bool)
	for _, od := range allOpens {
		if od.Symbol == symbol {
			curOrders = append(curOrders, od)
			curMap[od.ID] = true
			if od.Exit != nil {
				curMap[-od.ID] = true
			}
		}
	}
	if len(curOrders) == 0 && !o.checkWallets() {
		return nil
	}
	curOrders, err := o.fillPendingOrdersAll(curOrders, curMap, evt)
	if err != nil {
		return err
	}
	return o.updateProfitAndWallets(allOpens, curOrders, evt)
}

func (o *LocalOrderMgr) updateProfitAndWallets(allOpens, curOrders []*ormo.InOutOrder, evt *orm.DataSeries) *errs.Error {
	// Update all orders to profit at the end of the bar
	// 更新所有订单在bar结束时利润
	err := o.OrderMgr.UpdateByDataSeries(curOrders, evt)
	if err != nil {
		return err
	}
	if o.isContract() && o.checkWallets() {
		// Update all order margins and wallet status of this pricing currency for the contract
		// 为合约更新此定价币的所有订单保证金和钱包情况
		code, parseErr := o.settleCodeOf(evt.Symbol())
		if parseErr != nil {
			return parseErr
		}
		var orders []*ormo.InOutOrder
		for _, od := range allOpens {
			odSettle, parseErr := o.settleCodeOf(od.Symbol)
			if parseErr != nil {
				return parseErr
			}
			if odSettle == code && od.Status < ormo.InOutStatusFullExit {
				orders = append(orders, od)
			}
		}
		wallets := o.walletsForOrder()
		err = wallets.UpdateOds(orders, code)
	}
	return err
}

// settleCodeOf returns the settlement (pricing) coin of a symbol. Parsing it per open order on every bar is
// wasteful, and the result only depends on the symbol, so successful lookups are remembered.
func (o *LocalOrderMgr) settleCodeOf(symbol string) (string, *errs.Error) {
	if code, ok := o.settleCodes[symbol]; ok {
		return code, nil
	}
	parts, err := o.priceSymbolParts(symbol)
	if err != nil {
		return "", err
	}
	if o.settleCodes == nil {
		o.settleCodes = make(map[string]string)
	}
	o.settleCodes[symbol] = parts[2]
	return parts[2], nil
}

func (o *LocalOrderMgr) fillPendingOrdersAll(orders []*ormo.InOutOrder, curMap map[int64]bool, evt *orm.DataSeries) ([]*ormo.InOutOrder, *errs.Error) {
	_, newOrderCount, err := o.fillPendingOrdersPass(orders, evt)
	if err != nil {
		return orders, err
	}
	// 在订单事件回调中可能触发新订单入场
	checkCount := 0
	for newOrderCount > 0 {
		openOds, lock := o.openOrders()
		var newOds []*ormo.InOutOrder
		lock.Lock()
		for _, od := range openOds {
			if !(evt == nil || od.Symbol == evt.Symbol()) {
				continue
			}
			if _, ok := curMap[od.ID]; !ok {
				newOds = append(newOds, od)
				orders = append(orders, od)
				curMap[od.ID] = true
			}
			if od.Exit != nil {
				if _, ok := curMap[-od.ID]; !ok {
					newOds = append(newOds, od)
					curMap[-od.ID] = true
				}
			}
		}
		lock.Unlock()
		if len(newOds) > 0 {
			// openOds is a map, so its iteration order is not a historical
			// order that frozen replay can preserve.
			o.sortMapOrdersForBacktest(newOds)
			_, newOrderCount, err = o.fillPendingOrdersPass(newOds, evt)
			if err != nil {
				return orders, err
			}
			checkCount += 1
			if checkCount > 30 {
				return orders, errs.NewMsg(errs.CodeRunTime, "OpenOrder in OnOrderChange callstack exceed 30 times")
			}
		} else {
			break
		}
	}
	return orders, nil
}

func (o *LocalOrderMgr) beginSimOrderMatch() {
	if o != nil && o.runtimeDeps {
		if o.runtimeCore != nil {
			o.runtimeCore.BeginSimOrderMatch()
		}
		return
	}
	core.SimOrderMatch = true
	core.NewNumInSim = 0
}

func (o *LocalOrderMgr) endSimOrderMatch() int {
	if o != nil && o.runtimeDeps {
		if o.runtimeCore != nil {
			return o.runtimeCore.EndSimOrderMatch()
		}
		return 0
	}
	count := core.NewNumInSim
	core.SimOrderMatch = false
	return count
}

func (o *LocalOrderMgr) sortMapOrdersForBacktest(orders []*ormo.InOutOrder) {
	if !o.isBacktest() || len(orders) < 2 {
		return
	}
	sortOrdersByID(orders)
}

// sortOrdersForBacktest enforces deterministic order iteration only in backtests.
func sortOrdersForBacktest(orders []*ormo.InOutOrder) {
	if !core.BackTestMode || preserveFrozenReplayExecutionOrder() || len(orders) < 2 {
		return
	}
	sortOrdersByID(orders)
}

func sortMapOrdersForBacktest(orders []*ormo.InOutOrder) {
	if !core.BackTestMode || len(orders) < 2 {
		return
	}
	sortOrdersByID(orders)
}

func sortOrdersByID(orders []*ormo.InOutOrder) {
	sort.Slice(orders, func(i, j int) bool {
		return orders[i].ID < orders[j].ID
	})
}

/*
fillPendingOrders
Fills orders waiting for exchange response. Cannot be used for real trading; can be used for backtesting, simulated real trading, etc.
填充等待交易所响应的订单。不可用于实盘；可用于回测、模拟实盘等。
*/
func (o *LocalOrderMgr) fillPendingOrders(orders []*ormo.InOutOrder, evt *orm.DataSeries) (int, *errs.Error) {
	affectNum, _, err := o.fillPendingOrdersPass(orders, evt)
	return affectNum, err
}

func (o *LocalOrderMgr) peekProtectionMatch(od *ormo.InOutOrder, bar *orm.SeriesOHLCV, tf string) (execution.OHLCProtectionFill, bool) {
	if bar == nil || od == nil {
		return execution.OHLCProtectionFill{}, false
	}
	sl := od.GetStopLoss()
	_, rung, _ := od.NextTakeProfitRung()
	var tpView *execution.OHLCProtection
	if rung != nil {
		tpView = &execution.OHLCProtection{Price: rung.Price, Limit: rung.Limit}
	} else {
		tpView = ohlcProtectionView(od.GetTakeProfit())
	}
	if sl == nil && tpView == nil {
		return execution.OHLCProtectionFill{}, false
	}
	tfSecs := float64(utils.TFToSecs(tf))
	fill := o.ohlcProfile().MatchProtection(bar, od.Short, ohlcProtectionView(sl), tpView, 0, tfSecs, o.priceNow())
	if !fill.HitSL && !fill.HitTP {
		return fill, false
	}
	return fill, true
}

func (o *LocalOrderMgr) fillPendingOrdersPass(orders []*ormo.InOutOrder, evt *orm.DataSeries) (affectNum int,
	newOrderCount int, resultErr *errs.Error) {
	orders = executionOrderView(orders, o.executionDeps())
	o.beginSimOrderMatch()
	defer func() { newOrderCount = o.endSimOrderMatch() }()
	bar := seriesOHLCVCompat(evt)
	const (
		actTrigger = 1
		actPending = 2
		actOCO     = 3
	)
	type barActionItem struct {
		kind          int
		origIdx       int
		od            *ormo.InOutOrder
		exOrder       *ormo.ExOrder
		matchTf       string
		odTFSecs      int
		price         float64
		fillMS        int64
		fillBarRate   float64
		stopTriggered bool
		ocoGroup      string
	}
	var actions []barActionItem
	var handledOCO map[string]bool
	for origIdx, od := range orders {
		if od == nil || od.Status >= ormo.InOutStatusFullExit {
			continue
		}
		matchTf := o.effectiveMatchTimeFrame(od, evt)
		if evt != nil && evt.TimeFrame != matchTf {
			continue
		}
		exOrder := getPendingSub(od)
		if exOrder == nil {
			if od.ExitTag == "" && evt != nil {
				if pFill, hit := o.peekProtectionMatch(od, bar, matchTf); hit {
					sortMS := pFill.TimeMS
					if !pFill.Ready {
						sortMS = bar.Time
					}
					actions = append(actions, barActionItem{
						kind: actTrigger, origIdx: origIdx, od: od, matchTf: matchTf,
						fillMS: sortMS, fillBarRate: pFill.Rate,
					})
				}
			}
			continue
		}
		if evt != nil && evt.EndMS > 0 && evt.EndMS <= exOrder.CreateAt {
			// Created at/after this bar closed (e.g. refine bar ending at the decision bar's close): fill from the next bar.
			continue
		}
		if exOrder.Enter && evt != nil && od.OCOGroup != "" {
			ocoKey := od.Symbol + "\x00" + od.Strategy + "\x00" + od.OCOGroup
			if handledOCO[ocoKey] {
				continue
			}
			if handledOCO == nil {
				handledOCO = make(map[string]bool)
			}
			handledOCO[ocoKey] = true
			odTFSecs := utils.TFToSecs(matchTf)
			odType := o.orderType()
			if exOrder.OrderType != "" {
				odType = exOrder.OrderType
			}
			pFill, _ := o.ohlcProfile().MatchPending(bar, execution.OHLCOrder{
				OrderType: odType, IsBuy: exOrder.Side == banexg.OdSideBuy,
				Enter: true, Short: od.Short, Price: exOrder.Price,
				Stop: od.Stop, CreateAt: exOrder.CreateAt,
			}, odTFSecs, o.backtestNetCost())
			actions = append(actions, barActionItem{
				kind: actOCO, origIdx: origIdx, od: od, ocoGroup: od.OCOGroup,
				matchTf: matchTf, fillMS: pFill.TimeMS, fillBarRate: pFill.Rate,
			})
			continue
		}
		odType := o.orderType()
		if exOrder.OrderType != "" {
			odType = exOrder.OrderType
		}
		price := exOrder.Price
		odTFSecs := utils.TFToSecs(matchTf)
		fillMS := exOrder.CreateAt + int64(o.backtestNetCost()*1000)
		var fillBarRate float64
		var stopTriggered bool
		if evt == nil {
			if o.isBacktest() {
				price = o.lastBarPrice(od.Symbol)
			} else {
				price = o.priceSafeExp(od.Symbol, "", com.Day10MSecs)
			}
			if price < 0 && !nonFiniteFillPrice(price) {
				continue
			}
		} else {
			fill, matched := o.ohlcProfile().MatchPending(bar, execution.OHLCOrder{
				OrderType: odType, IsBuy: exOrder.Side == banexg.OdSideBuy,
				Enter: exOrder.Enter, Short: od.Short, Price: exOrder.Price,
				Stop: od.Stop, CreateAt: exOrder.CreateAt,
			}, odTFSecs, o.backtestNetCost())
			if !matched {
				if fill.StopTriggered {
					od.Stop = 0
				}
				continue
			}
			price, fillMS, fillBarRate = fill.Price, fill.TimeMS, fill.Rate
			stopTriggered = fill.StopTriggered
		}
		actions = append(actions, barActionItem{
			kind: actPending, origIdx: origIdx, od: od, exOrder: exOrder, matchTf: matchTf,
			odTFSecs: odTFSecs, price: price, fillMS: fillMS, fillBarRate: fillBarRate, stopTriggered: stopTriggered,
		})
	}
	if evt != nil && len(actions) > 1 && !preserveFrozenReplayExecutionOrder(o.executionDeps()) {
		sort.SliceStable(actions, func(i, j int) bool {
			a, b := actions[i], actions[j]
			if math.Abs(a.fillBarRate-b.fillBarRate) > 1e-12 {
				return a.fillBarRate < b.fillBarRate
			}
			if a.fillMS != b.fillMS {
				return a.fillMS < b.fillMS
			}
			return a.origIdx < b.origIdx
		})
	}
	for _, act := range actions {
		od := act.od
		if od == nil || od.Status >= ormo.InOutStatusFullExit {
			continue
		}
		switch act.kind {
		case actTrigger:
			if od.ExitTag == "" && getPendingSub(od) == nil {
				if err := o.tryFillTriggers(od, bar, act.matchTf, 0); err != nil {
					return 0, 0, err
				}
			}
		case actOCO:
			filled, err := o.matchOCOPendingGroup(orders, od.Symbol, od.Strategy, act.ocoGroup, evt, bar, evt.TimeFrame)
			if err != nil {
				return 0, 0, err
			}
			affectNum += filled
		case actPending:
			if getPendingSub(od) != act.exOrder {
				continue
			}
			if act.stopTriggered {
				if err := validatePendingFillPrice(od.Symbol, act.price, act.fillMS, bar, act.fillBarRate); err != nil {
					return 0, 0, err
				}
				od.Stop = 0
			}
			var err *errs.Error
			if act.exOrder.Enter {
				err = o.fillPendingEnterWithBar(od, act.price, act.fillMS, bar, act.fillBarRate)
				if err == nil && evt != nil {
					// 入场后可能立刻触发止损/止盈
					err = o.tryFillTriggers(od, bar, act.matchTf, act.fillBarRate)
				}
			} else {
				err = o.fillPendingExitWithBar(od, act.price, act.fillMS, bar, act.fillBarRate)
			}
			if err != nil {
				return 0, 0, err
			}
			affectNum += 1
		}
	}
	// Forced liquidation of limit entry orders that have not been executed within a timeout period
	// 强制平仓超时未成交的限价入场单
	curMS := o.priceNow()
	for _, od := range orders {
		if od.Status > ormo.InOutStatusInit || od.Enter.Price == 0 ||
			!strings.Contains(od.Enter.OrderType, banexg.OdTypeLimit) {
			// Skip entered and non-limit orders
			// 跳过已入场的以及非限价单
			continue
		}
		stopAfter := od.GetInfoInt64(ormo.OdInfoStopAfter)
		if stopAfter > 0 && stopAfter <= curMS {
			err := o.localExit(od, stopAfter, core.ExitTagEntExp, od.InitPrice, "reach StopEnterBars", "")
			o.fireOdChange(od, strat.OdChgExitFill)
			if err != nil {
				o.Logger().Error("local exit for StopEnterBars fail", zap.String("key", od.Key()), zap.Error(err))
			}
		}
	}
	return affectNum, 0, nil
}

func stopEntryTriggered(isBuy bool, trigger, low, high float64) bool {
	return stopEntryTriggeredWith(isBuy, trigger, low, high, legacyIntrabarEnabled())
}

func stopEntryTriggeredWith(isBuy bool, trigger, low, high float64, legacyIntrabar bool) bool {
	return (execution.OHLCProfile{LegacyIntrabar: legacyIntrabar}).StopEntryTriggered(isBuy, trigger, low, high)
}

func (o *LocalOrderMgr) cutSeriesFromRate(bar *orm.SeriesOHLCV, tfMSecs int64, rate float64) *orm.SeriesOHLCV {
	return cutSeriesFromRateWithLegacy(bar, tfMSecs, rate, o.legacyIntrabarEnabled())
}

func (o *LocalOrderMgr) withSimFillContext(symbol string, fillPrice float64, fillMS int64, bar *orm.SeriesOHLCV, fillBarRate float64, fn func()) {
	if o == nil || !o.isBacktest() || bar == nil || fillMS <= 0 {
		fn()
		return
	}
	oldClockMS := o.priceNow()
	cbMS := fillMS
	tfMSecs := bar.EndMS - bar.Time
	if tfMSecs <= 0 && bar.TimeFrame != "" {
		tfMSecs = int64(utils.TFToSecs(bar.TimeFrame)) * 1000
	}
	if fillBarRate > 0 && bar.Time > 0 && tfMSecs > 1000 && cbMS < bar.Time+1000 {
		cbMS = bar.Time + 1000
	}
	if cbMS >= oldClockMS {
		fn()
		return
	}
	oldBarPrice := o.lastBarPrice(symbol)
	oldBarTime := o.lastBarTime(symbol)
	if o.clock != nil {
		o.clock.SetTimeMS(cbMS)
	} else {
		btime.SetTimeMS(cbMS)
	}
	if symbol != "" && fillPrice > 0 {
		if o.prices != nil {
			o.prices.SetBarPriceAt(cbMS, symbol, fillPrice)
		} else if !o.runtimeDeps {
			com.SetBarPrice(symbol, fillPrice)
		}
	}
	defer func() {
		restoreMS := max(oldClockMS, o.priceNow())
		if o.clock != nil {
			o.clock.SetTimeMS(restoreMS)
		} else {
			btime.SetTimeMS(restoreMS)
		}
		if symbol != "" && oldBarPrice > 0 && oldBarTime >= cbMS {
			if o.prices != nil {
				o.prices.SetBarPriceAt(oldBarTime, symbol, oldBarPrice)
			} else if !o.runtimeDeps {
				com.SetBarPrice(symbol, oldBarPrice)
			}
		}
	}()
	fn()
}

func nonFiniteFillPrice(price float64) bool {
	return math.IsNaN(price) || math.IsInf(price, 0)
}

func validatePendingFillPrice(symbol string, price float64, fillMS int64, bar *orm.SeriesOHLCV, fillBarRate float64) *errs.Error {
	if !nonFiniteFillPrice(price) {
		return nil
	}
	if bar == nil {
		return errs.NewMsg(core.ErrInvalidCost, "non-finite pending fill price for %s: price=%g fill_time=%d",
			symbol, price, fillMS)
	}
	return errs.NewMsg(core.ErrInvalidCost,
		"non-finite pending fill price for %s: price=%g fill_time=%d bar_time=%d open=%g high=%g low=%g close=%g fill_rate=%g",
		symbol, price, fillMS, bar.Time, bar.Open, bar.High, bar.Low, bar.Close, fillBarRate)
}

func (o *LocalOrderMgr) fillPendingEnter(od *ormo.InOutOrder, price float64, fillMS int64) *errs.Error {
	return o.fillPendingEnterWithBar(od, price, fillMS, nil, 0)
}

func (o *LocalOrderMgr) fillPendingEnterWithBar(od *ormo.InOutOrder, price float64, fillMS int64, bar *orm.SeriesOHLCV, fillBarRate float64) *errs.Error {
	if err := validatePendingFillPrice(od.Symbol, price, fillMS, bar, fillBarRate); err != nil {
		return err
	}
	wallets := o.walletsForOrder()
	_, err := wallets.EnterOd(od)
	if err != nil {
		if err.Code == core.ErrLowFunds {
			err = o.localExit(od, fillMS, core.ExitTagForceExit, od.InitPrice, err.Error(), "")
			o.fireOdChange(od, strat.OdChgExitFill)
			o.onLowFunds()
			return err
		}
		return err
	}
	exchange := o.exchangeClient()
	if exchange == nil {
		return errs.NewMsg(core.ErrExgNotInit, "exchange is required to fill %s", od.Symbol)
	}
	market, entPrice, err := execution.OHLCEntryPrice(exchange, od.Symbol, price)
	if err != nil {
		return err
	}
	exOrder := od.Enter
	if exOrder.Amount == 0 {
		if od.Short && !o.isContract() {
			// Spot short order, quantity must be given
			// 现货空单，必须给定数量
			return errs.NewMsg(core.ErrInvalidCost, "EnterAmount is required")
		}
		var entAmount float64
		entAmount, exOrder.Amount, err = execution.OHLCEntryAmount(exchange, market, od.QuoteCost, entPrice)
		if err != nil || exOrder.Amount == 0 {
			if err != nil {
				if o.showLog {
					o.Logger().Warn("prec enter amount fail", zap.String("symbol", od.Symbol),
						zap.Float64("amt", entAmount), zap.Error(err))
				}
			} else {
				num, _ := o.zeroAmts[od.Symbol]
				o.zeroAmts[od.Symbol] = num + 1
			}
			reason := "zero entry amount"
			if err != nil {
				reason = err.Error()
			}
			err = o.localExit(od, fillMS, core.ExitTagFatalErr, od.InitPrice, reason, "")
			_, quote, _, _ := core.SplitSymbol(od.Symbol)
			wallets.Cancel(od.Key(), quote, 0, true)
			o.fireOdChange(od, strat.OdChgExitFill)
			return err
		}
	}
	if exOrder.Price == 0 {
		exOrder.Price = entPrice
	}
	updateTime := fillMS
	exOrder.UpdateAt = updateTime
	if exOrder.CreateAt == 0 {
		exOrder.CreateAt = updateTime
	}
	exOrder.Filled = exOrder.Amount
	exOrder.Average = entPrice
	exOrder.Status = ormo.OdStatusClosed
	err = o.updateOrderFee(od, entPrice, true)
	if err != nil {
		return err
	}
	wallets.ConfirmOdEnter(od, entPrice)
	od.Status = ormo.InOutStatusFullEnter
	od.DirtyEnter = true
	od.DirtyMain = true
	od.ResolveTakeProfits(entPrice)
	o.cancelOCOSiblings(od, fillMS)
	err = od.UpdateTrailing(entPrice)
	if err != nil {
		return err
	}
	if o.isLive() {
		err = od.Save()
		if err != nil {
			o.Logger().Error("save order fail", zap.String("acc", o.Account),
				zap.String("key", od.Key()), zap.Error(err))
		}
	}
	o.withSimFillContext(od.Symbol, entPrice, fillMS, bar, fillBarRate, func() {
		o.callBack(od, true)
		o.fireOdChange(od, strat.OdChgEnterFill)
	})
	return nil
}

func (o *LocalOrderMgr) matchOCOPendingGroup(orders []*ormo.InOutOrder, symbol, strategy, ocoGroup string,
	evt *orm.DataSeries, bar *orm.SeriesOHLCV, tf string,
) (int, *errs.Error) {
	type ocoCandidate struct {
		od      *ormo.InOutOrder
		matchTf string
		tfSecs  int
		fill    execution.OHLCFill
		matched bool
	}
	profile := o.ohlcProfile()
	netCost := o.backtestNetCost()
	var candidates []ocoCandidate
	for _, od := range orders {
		if od == nil || od.Status != ormo.InOutStatusInit || od.ExitTag != "" ||
			od.Symbol != symbol || od.Strategy != strategy || od.OCOGroup != ocoGroup {
			continue
		}
		matchTf := o.effectiveMatchTimeFrame(od, evt)
		if matchTf != tf {
			continue
		}
		exOrder := getPendingSub(od)
		if exOrder == nil || !exOrder.Enter {
			continue
		}
		odType := o.orderType()
		if exOrder.OrderType != "" {
			odType = exOrder.OrderType
		}
		tfSecs := utils.TFToSecs(matchTf)
		fill, matched := profile.MatchPending(bar, execution.OHLCOrder{
			OrderType: odType, IsBuy: exOrder.Side == banexg.OdSideBuy,
			Enter: true, Short: od.Short, Price: exOrder.Price,
			Stop: od.Stop, CreateAt: exOrder.CreateAt,
		}, tfSecs, netCost)
		if matched {
			if err := validatePendingFillPrice(od.Symbol, fill.Price, fill.TimeMS, bar, fill.Rate); err != nil {
				return 0, err
			}
		}
		candidates = append(candidates, ocoCandidate{
			od: od, matchTf: matchTf, tfSecs: tfSecs, fill: fill, matched: matched,
		})
	}
	bestIdx := -1
	for idx, c := range candidates {
		if !c.matched {
			continue
		}
		if bestIdx < 0 {
			bestIdx = idx
			continue
		}
		best := candidates[bestIdx]
		if c.fill.Rate < best.fill.Rate-1e-12 ||
			math.Abs(c.fill.Rate-best.fill.Rate) <= 1e-12 && (c.fill.TimeMS < best.fill.TimeMS ||
				c.fill.TimeMS == best.fill.TimeMS && c.od.ID < best.od.ID) {
			bestIdx = idx
		}
	}
	if bestIdx < 0 {
		for _, c := range candidates {
			if c.fill.StopTriggered {
				c.od.Stop = 0
			}
		}
		return 0, nil
	}
	winner := candidates[bestIdx]
	for idx, c := range candidates {
		if idx != bestIdx && c.fill.StopTriggered && c.fill.Rate < winner.fill.Rate-1e-12 {
			c.od.Stop = 0
		}
	}
	if winner.fill.StopTriggered {
		winner.od.Stop = 0
	}
	err := o.fillPendingEnterWithBar(winner.od, winner.fill.Price, winner.fill.TimeMS, bar, winner.fill.Rate)
	if err != nil {
		return 0, err
	}
	err = o.tryFillTriggers(winner.od, bar, winner.matchTf, winner.fill.Rate)
	if err != nil {
		return 0, err
	}
	return 1, nil
}

func (o *LocalOrderMgr) cancelOCOSiblings(od *ormo.InOutOrder, cancelMS int64) {
	if od == nil || od.OCOGroup == "" {
		return
	}
	openOds, lock := o.openOrders()
	lock.Lock()
	var siblings []*ormo.InOutOrder
	for _, other := range openOds {
		if other == nil || other.ID == od.ID || other.OCOGroup != od.OCOGroup ||
			other.Symbol != od.Symbol || other.Strategy != od.Strategy {
			continue
		}
		if other.Status == ormo.InOutStatusInit && other.ExitTag == "" && (other.Enter == nil || other.Enter.Filled == 0) {
			siblings = append(siblings, other)
		}
	}
	lock.Unlock()
	if len(siblings) == 0 {
		return
	}
	o.sortMapOrdersForBacktest(siblings)
	for _, sib := range siblings {
		if sib.Status != ormo.InOutStatusInit || sib.ExitTag != "" || (sib.Enter != nil && sib.Enter.Filled > 0) {
			continue
		}
		if cancelMS <= 0 {
			cancelMS = o.priceNow()
		}
		err := o.localExit(sib, cancelMS, ExitTagOCOCancel, sib.InitPrice, "oco_cancel", "")
		o.fireOdChange(sib, strat.OdChgExitFill)
		if err != nil {
			o.Logger().Error("cancel OCO sibling fail", zap.String("key", sib.Key()), zap.Error(err))
		}
	}
}

func (o *LocalOrderMgr) fillPendingExit(od *ormo.InOutOrder, price float64, fillMS int64) *errs.Error {
	return o.fillPendingExitWithBar(od, price, fillMS, nil, 0)
}

func (o *LocalOrderMgr) fillPendingExitWithBar(od *ormo.InOutOrder, price float64, fillMS int64, bar *orm.SeriesOHLCV, fillBarRate float64) *errs.Error {
	if err := validatePendingFillPrice(od.Symbol, price, fillMS, bar, fillBarRate); err != nil {
		return err
	}
	wallets := o.walletsForOrder()
	exOrder := od.Exit
	wallets.ExitOd(od, exOrder.Amount)
	if exOrder.Filled == 0 {
		od.ExitAt = fillMS
	}
	exOrder.UpdateAt = fillMS
	exOrder.CreateAt = fillMS
	exOrder.Status = ormo.OdStatusClosed
	exOrder.Price = price
	exOrder.Filled = exOrder.Amount
	exOrder.Average = price
	err := o.updateOrderFee(od, price, false)
	if err != nil {
		return err
	}
	od.Status = ormo.InOutStatusFullExit
	od.DirtyMain = true
	od.DirtyExit = true
	_ = o.finishOrder(od)
	wallets.ConfirmOdExit(od, price)
	if o.isLive() {
		err = od.Save()
		if err != nil {
			o.Logger().Error("save order fail", zap.String("acc", o.Account),
				zap.String("key", od.Key()), zap.Error(err))
		}
	}
	o.withSimFillContext(od.Symbol, price, fillMS, bar, fillBarRate, func() {
		o.callBack(od, false)
		o.fireOdChange(od, strat.OdChgExitFill)
	})
	return nil
}

// tryFillTriggers matches the protections of od on the part of bar after afterRate. bar is always the complete
// matching bar; fill times and rates are reported relative to it.
func (o *LocalOrderMgr) tryFillTriggers(od *ormo.InOutOrder, bar *orm.SeriesOHLCV, tf string,
	afterRate float64,
) *errs.Error {
	if bar == nil || od == nil {
		return nil
	}
	tfSecs := float64(utils.TFToSecs(tf))
	tfMSecs := int64(tfSecs * 1000)
	origBar := bar
	curBar := bar
	curAfterRate := afterRate
	origProgressRate := afterRate
	// curStartRate is the position of curBar's open inside origBar. Without the legacy intrabar path the remainder
	// of the bar is matched, and the profile reports rates relative to that remainder.
	curStartRate := 0.0
	if !o.legacyIntrabarEnabled() && afterRate > 0 {
		curBar = o.cutSeriesFromRate(origBar, tfMSecs, afterRate)
		curStartRate, curAfterRate = afterRate, 0
	}

	for step := 0; step < 32 && od != nil && od.Status < ormo.InOutStatusFullExit && od.ExitTag == ""; step++ {
		sl := od.GetStopLoss()
		rungIdx, rung, cutFrac := od.NextTakeProfitRung()
		var tp *ormo.TriggerState
		var tpView *execution.OHLCProtection
		if rung != nil {
			tpView = &execution.OHLCProtection{Price: rung.Price, Limit: rung.Limit}
		} else {
			tp = od.GetTakeProfit()
			tpView = ohlcProtectionView(tp)
		}
		if sl == nil && tpView == nil {
			return nil
		}
		profile := o.ohlcProfile()
		fill := profile.MatchProtection(
			curBar, od.Short, ohlcProtectionView(sl), tpView, curAfterRate,
			tfSecs, o.priceNow())
		if fill.Ready && curStartRate > 0 {
			nowMS := o.priceNow()
			fill.Rate = curStartRate + (1-curStartRate)*fill.Rate
			fill.TimeMS = nowMS - int64(tfSecs*(1-fill.Rate)*1000)
		}
		if fill.Ready && od.Enter != nil && od.Enter.UpdateAt > fill.TimeMS {
			// Entry times are truncated to seconds: a protection never fills before the entry it protects.
			fill.TimeMS = od.Enter.UpdateAt
		}
		if sl != nil {
			sl.Hit = fill.HitSL
		}
		if rung == nil && tp != nil {
			tp.Hit = fill.HitTP
		}
		hitSL, hitTP := fill.HitSL, fill.HitTP
		if !hitSL && !hitTP {
			return nil
		}
		od.DirtyInfo = true
		if !fill.Ready {
			return nil
		}
		if !hitSL && rung != nil {
			// Multi-stage take-profit ladder rung hit.
			exitTag := rung.Tag
			if exitTag == "" {
				exitTag = core.ExitTagTakeProfit
			}
			moveBE := rung.MoveSLToBreakeven
			od.CompleteTakeProfitRung(rungIdx)
			isPartial := cutFrac > 0 && cutFrac < 0.99 && od.Enter != nil && od.Enter.Amount*(1-cutFrac) > core.AmtDust
			if isPartial {
				part := o.CutOrder(od, cutFrac, 0)
				clearSplitPartProtections(part)
				if moveBE {
					od.TightenSLToBreakeven(0)
				}
				if err := od.Save(); err != nil {
					o.Logger().Error("save cutPart parent order fail", zap.String("key", od.Key()), zap.Error(err))
				}
				err := o.localExit(part, fill.TimeMS, exitTag, fill.Price, "", fill.OrderType)
				if err != nil && part.Exit == nil {
					return err
				}
				wallets := o.walletsForOrder()
				wallets.ExitOd(part, part.Exit.Amount)
				_ = o.finishOrder(part)
				wallets.ConfirmOdExit(part, part.Exit.Price)
				o.withSimFillContext(part.Symbol, part.Exit.Price, fill.TimeMS, origBar, fill.Rate, func() {
					o.callBack(part, false)
					o.fireOdChange(part, strat.OdChgExitFill)
				})
				if err != nil {
					return err
				}
				if o.legacyIntrabarEnabled() {
					curAfterRate = fill.Rate
				} else {
					origProgressRate = profile.MarketRate(origBar, fill.TriggerPrice, od.Short, true, origProgressRate)
					curBar = o.cutSeriesFromRate(origBar, tfMSecs, origProgressRate)
					curStartRate, curAfterRate = origProgressRate, 0
				}
				continue
			}
			err := o.localExit(od, fill.TimeMS, exitTag, fill.Price, "", fill.OrderType)
			if err != nil && od.Exit == nil {
				return err
			}
			wallets := o.walletsForOrder()
			wallets.ExitOd(od, od.Exit.Amount)
			_ = o.finishOrder(od)
			wallets.ConfirmOdExit(od, od.Exit.Price)
			o.withSimFillContext(od.Symbol, od.Exit.Price, fill.TimeMS, origBar, fill.Rate, func() {
				o.callBack(od, false)
				o.fireOdChange(od, strat.OdChgExitFill)
			})
			return err
		}

		var amtRate float64
		var exitTag string
		if hitSL {
			amtRate = sl.Rate
			if sl.Tag != "" {
				exitTag = sl.Tag
			} else {
				exitTag = core.ExitTagStopLoss
				od.UpdateProfits(fill.CandidatePrice)
				if od.ProfitRate >= 0 {
					exitTag = core.ExitTagSLTake
				}
			}
		} else {
			amtRate = tp.Rate
			if tp.Tag != "" {
				exitTag = tp.Tag
			} else {
				exitTag = core.ExitTagTakeProfit
			}
		}
		targetOd := od
		if amtRate > 0 && amtRate <= 0.99 {
			// Partial withdrawal
			// 部分退出
			part := o.CutOrder(od, amtRate, 0)
			clearSplitPartProtections(part)
			if sl != nil && sl.Hit {
				_ = od.SetStopLoss(nil)
			} else {
				_ = od.SetTakeProfit(nil)
			}
			err := od.Save()
			if err != nil {
				o.Logger().Error("save cutPart parent order fail", zap.String("key", od.Key()), zap.Error(err))
			}
			targetOd = part
		}
		if hitSL && hitTP {
			targetOd.SetInfo(ormo.OdInfoSLTP, "yes")
		}
		err := o.localExit(targetOd, fill.TimeMS, exitTag, fill.Price, "", fill.OrderType)
		if err != nil && targetOd.Exit == nil {
			// localExit failed before the exit leg was built; continuing would panic on od.Exit
			return err
		}
		wallets := o.walletsForOrder()
		wallets.ExitOd(targetOd, targetOd.Exit.Amount)
		_ = o.finishOrder(targetOd)
		wallets.ConfirmOdExit(targetOd, targetOd.Exit.Price)
		o.withSimFillContext(targetOd.Symbol, targetOd.Exit.Price, fill.TimeMS, origBar, fill.Rate, func() {
			o.callBack(targetOd, false)
			o.fireOdChange(targetOd, strat.OdChgExitFill)
		})
		return err
	}
	return nil
}

func clearSplitPartProtections(part *ormo.InOutOrder) {
	if part == nil {
		return
	}
	part.SetInfo(ormo.OdInfoStopLoss, nil)
	part.SetInfo(ormo.OdInfoTakeProfit, nil)
	part.SetInfo(ormo.OdInfoTakeProfits, nil)
	part.SetInfo(ormo.OdInfoCallbackPct, nil)
	part.SetInfo(ormo.OdInfoActivePrice, nil)
	part.SetInfo(ormo.OdInfoTrailingBest, nil)
	part.SetInfo(ormo.OdInfoTrailingID, nil)
	part.SetInfo(ormo.OdInfoLocalTrailing, nil)
}

func ohlcProtectionView(trigger *ormo.TriggerState) *execution.OHLCProtection {
	if trigger == nil {
		return nil
	}
	return &execution.OHLCProtection{Price: trigger.Price, Limit: trigger.Limit, Hit: trigger.Hit}
}

func (o *LocalOrderMgr) onLowFunds() {
	// If the balance is insufficient and there are no orders entered, the backtest will be terminated early.
	// 如果余额不足，且没有入场的订单，则提前终止回测
	var openNum int
	if o.runtimeDeps {
		openNum = o.orderState().OpenNum(o.Account, ormo.InOutStatusPartEnter)
	} else {
		openNum = ormo.OpenNum(o.Account, ormo.InOutStatusPartEnter)
	}
	if openNum > 0 {
		return
	}
	wallets := o.walletsForOrder()
	value := wallets.TotalLegal(nil, false)
	if value < core.MinStakeAmount {
		o.Logger().Warn("wallet low funds, no open orders, stop backTest..")
		if o.stopBacktest != nil {
			o.stopBacktest()
		} else if stopAll := o.stopAll(); stopAll != nil {
			stopAll()
		}
		o.setBotRunning(false)
	}
}

func (o *LocalOrderMgr) OnEnvEnd(evt *orm.DataSeries) *errs.Error {
	err := o.exitAndFill(&strat.ExitReq{
		Tag:  core.ExitTagEnvEnd,
		Dirt: core.OdDirtBoth,
	}, evt, true)
	return err
}

// cleanUpAt applies the same complete cleanup path used at the end of a
// backtest, but at an explicit historical cutoff.
func (o *LocalOrderMgr) cleanUpAt(atMS int64) *errs.Error {
	if atMS <= 0 {
		return errs.NewMsg(core.ErrBadConfig, "historical cleanup cutoff is invalid: %d", atMS)
	}
	oldMS := o.priceNow()
	oldNoEnter, hadNoEnter := o.noEnterUntilFor(o.Account)
	if o.clock != nil {
		o.clock.SetTimeMS(atMS)
	} else {
		btime.SetTimeMS(atMS)
	}
	defer func() {
		if o.clock != nil {
			o.clock.SetTimeMS(oldMS)
		} else {
			btime.SetTimeMS(oldMS)
		}
		if hadNoEnter {
			o.setNoEnterUntil(o.Account, oldNoEnter)
		} else {
			o.setNoEnterUntil(o.Account, 0)
		}
	}()
	return o.CleanUp()
}

// CloseBacktestOrdersAtWithState closes typed-runtime positions at a
// historical boundary without consulting the legacy order-manager registry.
func CloseBacktestOrdersAtWithState(state *TradingState, account string, atMS int64) *errs.Error {
	return closeBacktestOrdersAt(state, account, atMS)
}

func closeBacktestOrdersAt(state *TradingState, account string, atMS int64) *errs.Error {
	mgr, ok := getBatchOrderManager(state, account).(*LocalOrderMgr)
	if !ok || mgr == nil {
		return errs.NewMsg(core.ErrRunTime, "backtest order manager is not local")
	}
	return mgr.cleanUpAt(atMS)
}

func (o *LocalOrderMgr) exitAndFill(req *strat.ExitReq, evt *orm.DataSeries, noEnter bool) *errs.Error {
	pairs := ""
	if evt != nil {
		pairs = evt.Symbol()
	}
	orders, err := o.ExitOpenOrders(pairs, req)
	if err != nil {
		return err
	}
	if len(orders) > 0 {
		odMap := make(map[int64]bool)
		for _, od := range orders {
			odMap[od.ID] = true
			if od.Exit != nil {
				odMap[-od.ID] = true
			}
		}
		backUntil := int64(0)
		if noEnter {
			backUntil, _ = o.noEnterUntilFor(o.Account)
			o.setNoEnterUntil(o.Account, o.priceNow()+72*3600*1000)
		}
		_, err = o.fillPendingOrdersAll(orders, odMap, evt)
		if noEnter {
			o.setNoEnterUntil(o.Account, backUntil)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (o *LocalOrderMgr) ExitAndFill(orders []*ormo.InOutOrder, req *strat.ExitReq) *errs.Error {
	orders = executionOrderView(orders, o.executionDeps())
	for _, od := range orders {
		_, err := o.exitOrder(od, req)
		if err != nil {
			return err
		}
	}
	timeMS := o.priceNow()
	for _, od := range orders {
		var price float64
		if o.isBacktest() {
			price = o.lastBarPrice(od.Symbol)
		} else {
			price = o.priceExp(od.Symbol, "", com.Day10MSecs)
		}
		if price < 0 {
			return errs.NewMsg(core.ErrRunTime, "no historical price for %s", od.Symbol)
		}
		if o.isBacktest() && price > 0 {
			price = o.applyExitPolicy(od, req, price)
			// 053: forced exits (data gap, bot_stop, force) are market fills and pay the slippage too; a long
			// exit sells (adverse = lower), a short exit buys (adverse = higher)
			price = o.ohlcProfile().Slip(price, od.Short)
		}
		fillMS := timeMS
		if o.isBacktest() && (req.Tag == ExitTagDelist || req.Tag == ExitTagDataGap) {
			// 066: the fill time of a delist / data-gap exit is the time of the symbol's last valid bar, not
			// the current (or backtest end) clock: funding, holding span and margin release follow it
			if last := o.lastBarTime(od.Symbol); last > 0 && last < fillMS {
				fillMS = last
			}
			if req.Tag == ExitTagDataGap {
				// 071: a recovered gap is only confirmed after the confirmation delay (or at recovery when
				// earlier): funding and the holding span run until then, not until the last pre-gap bar
				fillMS = o.gapFillTime(od, fillMS, timeMS, req)
			}
		}
		err := o.fillPendingExit(od, price, fillMS)
		if err != nil {
			return err
		}
	}
	return nil
}

func (o *LocalOrderMgr) CleanUp() *errs.Error {
	if err := o.exitDelisted(); err != nil {
		return err
	}
	exitReq := &strat.ExitReq{
		Tag:   core.ExitTagBotStop,
		Dirt:  core.OdDirtBoth,
		Force: true,
	}
	openOds, lock := o.openOrders()
	lock.Lock()
	oldOpens := maps.Clone(openOds)
	lock.Unlock()
	err := o.exitAndFill(exitReq, nil, false)
	if err != nil {
		return err
	}
	lock.Lock()
	// 检查已平仓订单，将平仓时间大于当前时间的，置为BotStop退出
	for oid := range openOds {
		delete(oldOpens, oid)
	}
	curMS := o.priceNow()
	for _, od := range oldOpens {
		if od.ExitTag != "" && od.ExitAt > curMS && od.ExitTag != core.ExitTagBotStop {
			od.ExitTag = core.ExitTagBotStop
			// 回测无需持久化
		}
	}
	openOdList := executionOpenOrders(openOds, o.executionDeps())
	lock.Unlock()
	if len(openOdList) > 0 {
		exitOds := make([]*ormo.InOutOrder, 0, len(openOdList))
		odMap := make(map[int64]bool)
		var iod *ormo.InOutOrder
		for _, od := range openOdList {
			iod, err = o.exitOrder(od, exitReq)
			if err != nil {
				break
			}
			exitOds = append(exitOds, iod)
			odMap[iod.ID] = true
			if iod.Exit != nil {
				odMap[-iod.ID] = true
			}
		}
		if err == nil {
			o.setNoEnterUntil(o.Account, o.priceNow()+72*3600*1000)
			_, err = o.fillPendingOrdersAll(exitOds, odMap, nil)
		}
	}
	if err != nil {
		return err
	}
	if len(o.zeroAmts) > 0 {
		o.Logger().Warn("prec amount to zero", zap.Any("times", o.zeroAmts))
	}
	// Reset Unrealized P&L
	// 重置未实现盈亏
	wallets := o.walletsForOrder()
	for _, item := range wallets.Items {
		item.lock.Lock()
		item.UnrealizedPOL = 0
		item.UsedUPol = 0
		item.lock.Unlock()
	}
	lock.Lock()
	openNum := len(openOds)
	lock.Unlock()
	frozenNum := 0
	frozenTotal := float64(0)
	for _, item := range wallets.Items {
		item.lock.Lock()
		for _, amount := range item.Frozens {
			if math.Abs(amount) > core.AmtDust {
				frozenNum++
				frozenTotal += math.Abs(amount)
			}
		}
		item.lock.Unlock()
	}
	if openNum > 0 || frozenNum > 0 {
		return errs.NewMsg(core.ErrRunTime,
			"cleanup incomplete: %d open orders, %d frozen wallet entries (%.8f total)",
			openNum, frozenNum, frozenTotal)
	}
	// Filter unfilled orders
	// 过滤未入场订单
	if o.runtimeDeps {
		state := o.orderState()
		if state == nil {
			return errs.NewMsg(core.ErrRunTime, "runtime order state is required for cleanup")
		}
		state.FilterUnfilledHistoricalOrders()
	} else {
		ormo.FilterUnfilledHistoricalOrders()
	}
	return nil
}

func getPendingSub(od *ormo.InOutOrder) *ormo.ExOrder {
	if od.ExitTag != "" && od.Exit != nil && od.Exit.Status < ormo.OdStatusClosed {
		return od.Exit
	} else if od.Enter != nil && od.Enter.Status < ormo.OdStatusClosed {
		return od.Enter
	}
	return nil
}

func (o *LocalOrderMgr) simMarketPrice(bar *orm.SeriesOHLCV, rate float64) float64 {
	return simMarketPriceWithLegacy(bar, rate, o.legacyIntrabarEnabled())
}

func (o *LocalOrderMgr) simMarketRate(bar *orm.SeriesOHLCV, price float64, isBuy, isTrigger bool, minRate float64) float64 {
	return simMarketRateWithLegacy(bar, price, isBuy, isTrigger, minRate, o.legacyIntrabarEnabled())
}

func simMarketPrice(bar *orm.SeriesOHLCV, rate float64) float64 {
	return simMarketPriceWithLegacy(bar, rate, legacyIntrabarEnabled())
}

func simMarketPriceWithLegacy(bar *orm.SeriesOHLCV, rate float64, legacyIntrabar bool) float64 {
	start, _, _ := (execution.OHLCProfile{LegacyIntrabar: legacyIntrabar}).PriceRange(bar, rate)
	return start
}

func cutSeriesFromRate(bar *orm.SeriesOHLCV, tfMSecs int64, rate float64) *orm.SeriesOHLCV {
	return cutSeriesFromRateWithLegacy(bar, tfMSecs, rate, legacyIntrabarEnabled())
}

func cutSeriesFromRateWithLegacy(bar *orm.SeriesOHLCV, tfMSecs int64, rate float64, legacyIntrabar bool) *orm.SeriesOHLCV {
	return (execution.OHLCProfile{LegacyIntrabar: legacyIntrabar}).CutBar(bar, tfMSecs, rate)
}

func simMarketRate(bar *orm.SeriesOHLCV, price float64, isBuy, isTrigger bool, minRate float64) float64 {
	return simMarketRateWithLegacy(bar, price, isBuy, isTrigger, minRate, legacyIntrabarEnabled())
}

func simMarketRateWithLegacy(bar *orm.SeriesOHLCV, price float64, isBuy, isTrigger bool, minRate float64, legacyIntrabar bool) float64 {
	return (execution.OHLCProfile{LegacyIntrabar: legacyIntrabar}).MarketRate(bar, price, isBuy, isTrigger, minRate)
}

func legacyIntrabarEnabled() bool {
	return core.BackTestMode && config.Data.BTLegacyIntrabar
}

func makeLocalAfterEnter(o *LocalOrderMgr) FuncHandleIOrder {
	return func(order *ormo.InOutOrder) *errs.Error {
		// 伪时间增加1，避免同时多个订单下单key相同导致钱包扣除错误
		if !o.isBacktest() {
			return nil
		}
		if o.clock != nil {
			o.clock.AdvanceMS(1)
		} else {
			btime.AdvanceTimeMS(1)
		}
		return nil
	}
}

// ohlcProfile builds the backtest matching profile (intrabar path + 053 slippage) from this runtime's config.
func (o *LocalOrderMgr) ohlcProfile() execution.OHLCProfile {
	p := execution.OHLCProfile{LegacyIntrabar: o.legacyIntrabarEnabled()}
	if !o.isBacktest() {
		return p
	}
	if o.runtimeDeps {
		p.SlippageBps = o.runtimeCfg.slippageBps
		return p
	}
	p.SlippageBps = config.Data.BTSlippageBps
	return p
}
