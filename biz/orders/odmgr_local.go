package orders

import (
	"cmp"
	"maps"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	rollspkg "github.com/banbox/banbot/biz/rolls"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/sim"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// SimBroker is the backtest / simulation order manager: bar-driven matching (execution/sim), the account ledger
// and strategy callbacks, all in process. Live and dry-run accounts never use it; they are served by
// TSOrderMgr. The run mode is decided once when the broker is bound (backtest).
type SimBroker struct {
	EntryGate
	CallBack   func(order *ormo.InOutOrder, isEnter bool)
	AfterEnter FuncHandleIOrder
	AfterExit  FuncHandleIOrder
	Prices     *marketstate.PriceState
	Markets    *exgmarket.Markets
	Symbols    *catalog.Catalog
	Wallet     *accountpkg.VenueBalances
	// decisionClocks is the finest auxiliary timeframe each (strategy, instrument) pair decides orders on (backtest).
	decisionClockMu  sync.RWMutex
	decisionClocks   map[decisionClockKey]string
	hasDecisionClock atomic.Bool
	// fullBarAfterEntry: while set, the protections of an order that entered in the bar are matched on the whole bar
	// instead of what the synthetic path leaves after the entry (bt_intrabar_policy: adverse).
	fullBarAfterEntry bool
	// SubBars reads the stored bars of the adverse window period (bt_intrabar_adverse_tf); nil reads the runtime's
	// storage. Tests inject their own.
	SubBars   SubBarSource
	advMu     sync.Mutex
	advWins   map[advKey][]*orm.SeriesOHLCV // adverse sub-bars per entry bar; a nil value is a bar that fell back
	advMiss   map[*ormo.InOutOrder]struct{} // orders whose entry price no stored sub-bar contains
	advWindow atomic.Int64                  // entry bars whose window came from stored sub-bars
	advFall   atomic.Int64                  // entry bars that fell back to the whole bar
	// liqSlotMS and liqMarks hold the adverse prices of the instruments processed at the current bar time
	// (bt_liquidation_intrabar).
	liqSlotMS       int64
	fillTurnover    float64     // turnover of the bar of the entry being booked (bt_volume_cap_pct)
	paths           pathTracker // fills against their bars: path assumptions and participation (PathStats)
	decisionStamps  atomic.Int64
	liqMarks        map[*accountpkg.LedgerInst]float64
	adviceMu        sync.Mutex
	adviceCaps      map[*ormo.InOutOrder]adviceCap // unfinished orders the advice gate decided on
	seenSeriesMu    sync.RWMutex
	seenSeriesEndMS map[observedSeriesKey]int64
	signalLog       *BacktestSignalLog
	// sortedOpens caches the backtest order of the account's open orders, guarded by the open-order lock.
	sortedOpens []*ormo.InOutOrder

	fundingMu       sync.Mutex
	FundingRepo     ormSeries.SeriesRepo
	fundingLoaded   map[int32]bool
	fundingStored   map[int32][]fundingRatePoint
	fundingStreamed map[int32][]fundingRatePoint

	// rejects counts the orders the account ledger refused, by instrument and code (see surfaceReject).
	rejects map[rejectKey]int
	// forceClose marks the final close of a run: a close the rules would refuse now (T+N locks, suspension) is
	// booked as a fact instead of leaving the position open.
	forceClose bool
	// backtest is Core.BackTestMode read once at bind time: funding, gaps, rolls and the sim clock only run
	// in a backtest.
	Backtest bool

	showLog      bool
	ZeroAmts     map[string]int
	StopBacktest func()
	// simParallel is chosen when the manager is bound to its runtime: only with Core.ParallelOnBar() can ProcessOrders
	// run concurrently with itself, so only then it takes simMu; serial on-bar processing pays no lock.
	simParallel bool
	simMu       sync.Mutex
	// curEvt is the series row being matched (price band, status and adjustment factor of the bar).
	curEvt *orm.DataSeries
	// adjSubscribed tells that the manager observes the data layer's ex-date events.
	adjSubscribed bool
	// 066: simulated time of the last in-run delist sweep
	LastDelistSweepMS int64
	// rolls holds the closes of old contracts still working after a roll (see roll_close.go).
	Rolls rollCloses
}

type FnOdCb = func(od *ormo.InOutOrder, isEnter bool)

// InitSimOrderMgr installs a SimBroker for every tradable account of the runtime: order matching and wallet
// symbol accounting bound to one explicit Runtime. Backtest and optimisation use it; accounts served by an
// account owner (Hub / Shared) use InitTSOrderMgr instead.
func InitSimOrderMgr(deps *biz.RuntimeDeps, callBack FnOdCb, showLog bool, stops ...func()) {
	biz.RequireRuntimeDeps(deps)
	var stopBacktest func()
	if deps.Core != nil {
		stopBacktest = deps.Core.StopAllFunc()
	}
	if len(stops) > 0 {
		stopBacktest = stops[0]
	}
	for account, cfg := range ExecutionAccountConfigs(deps) {
		if cfg == nil || cfg.NoTrade {
			continue
		}
		manager := deps.Trading.OrderManager(account)
		if manager == nil {
			odMgr := &SimBroker{
				EntryGate:    EntryGate{Account: account},
				CallBack:     callBack,
				showLog:      showLog,
				ZeroAmts:     make(map[string]int),
				StopBacktest: stopBacktest,
			}
			odMgr.BindRuntimeDeps(deps)
			odMgr.simParallel = deps.Core != nil && deps.Core.ParallelOnBar()
			odMgr.subscribeAdjEvents(deps)
			odMgr.AfterEnter = makeLocalAfterEnter(odMgr)
			deps.Trading.SetOrderManager(account, odMgr)
			if state := odMgr.OrderState(); state != nil {
				state.SetRejectCrossedTriggers(odMgr.LegacyIntrabarEnabled())
			}
			continue
		}
		if odMgr, ok := manager.(*SimBroker); ok {
			odMgr.BindRuntimeDeps(deps)
			odMgr.simParallel = deps.Core != nil && deps.Core.ParallelOnBar()
			odMgr.CallBack = callBack
			odMgr.StopBacktest = stopBacktest
			odMgr.subscribeAdjEvents(deps)
		}
	}
}

// InitTSOrderMgr installs the TSOrderMgr of a runtime whose account is served by a Hub (deps.HubOrderBridge).
func InitTSOrderMgr(deps *biz.RuntimeDeps, callBack FnOdCb) {
	if deps.ExecKind() != biz.ExecHub {
		panic("biz: InitTSOrderMgr requires a Hub order bridge")
	}
	initTSOrderMgr(deps, callBack)
}

// InitBridgeOrderMgr installs the order manager of an account owned by an execution account owner: the
// TSOrderMgr over the runtime's Hub bridge (remote, embedded or the replay Hub of a backtest). A runtime without
// one has no such account and must use InitSimOrderMgr.
func InitBridgeOrderMgr(deps *biz.RuntimeDeps, callBack FnOdCb) {
	InitTSOrderMgr(deps, callBack)
}

// subscribeAdjEvents makes the manager observe the data layer's ex-date events (orm.AdjEvent): they become
// the dividend and split events of the account ledger. The strategy state has already rescaled the price
// levels of the orders when the observer runs.
func (o *SimBroker) subscribeAdjEvents(deps *biz.RuntimeDeps) {
	if o.adjSubscribed || deps.Strategies == nil {
		return
	}
	o.adjSubscribed = true
	deps.Strategies.AddAdjEventSub(func(evt *orm.AdjEvent) {
		if w := o.Wallet; w != nil && w.Ledger() != nil {
			w.Ledger().ObserveAdjEvent(evt)
		}
		rollspkg.RollPositions(deps.Strategies, func(j *strat.StratJob) bool { return j.Account == o.Account }, o, evt, o.Logger())
	})
}

func (o *SimBroker) ProcessOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	if o.IsBacktest() {
		if o.simParallel {
			o.simMu.Lock()
			defer o.simMu.Unlock()
		}
	}
	ents, exts, err := o.processJobOrders(job)
	if err == nil && o.IsBacktest() && job.Facts().Continuous() {
		// An exit of a position held on an earlier contract (a manual roll policy) gets no more bars: its
		// series stopped at the roll. It fills at that contract's last price now.
		if m := job.Facts().Mapped(); m != nil {
			for _, od := range exts {
				if od != nil && od.Sid != int64(m.ID) && od.Exit != nil && od.Exit.Filled == 0 {
					if fillErr := o.fillExitNow(od, &strat.ExitReq{Tag: od.ExitTag}); fillErr != nil {
						return ents, exts, fillErr
					}
				}
			}
		}
	}
	return ents, exts, err
}

func (o *SimBroker) UpdateByDataSeries(allOpens []*ormo.InOutOrder, evt *orm.DataSeries) *errs.Error {
	if evt == nil {
		return nil
	}
	if !evt.IsWarmUp {
		o.RecordSeriesObserved(evt.Sid, evt.TimeFrame, SeriesEndMSForMatch(evt))
		// settlement events due at the bar's start come first: day rolls, daily marks, funding, corporate actions
		if err := o.advanceLedger(evt); err != nil {
			return err
		}
	}
	if len(allOpens) == 0 {
		o.observeClose(evt)
		return nil
	}
	// Simulate order entry and exit, which are usually executed at the beginning of the bar
	// 模拟订单入场出场，入场出场一般在bar开始时执行
	var curOrders []*ormo.InOutOrder
	var curBuf [32]int64
	curMap := OrderIDSet{Ids: curBuf[:0]}
	for _, od := range allOpens {
		if od.Sid == int64(evt.Sid) {
			curOrders = append(curOrders, od)
			curMap.AddOrder(od)
		}
	}
	if len(curOrders) == 0 && !o.checkWallets() {
		o.observeClose(evt)
		return nil
	}
	curOrders, err := o.fillPendingOrdersAll(curOrders, &curMap, evt)
	if err != nil {
		return err
	}
	o.observeClose(evt)
	return o.updateProfitAndWallets(allOpens, curOrders, evt)
}

func (o *SimBroker) updateProfitAndWallets(allOpens, curOrders []*ormo.InOutOrder, evt *orm.DataSeries) *errs.Error {
	// Update all orders to profit at the end of the bar
	// 更新所有订单在bar结束时利润
	err := o.UpdateOrderProfits(curOrders, evt)
	if err != nil {
		return err
	}
	if o.checkWallets() {
		// liquidation is the ledger's decision: equity below the maintenance margin of the margined positions
		err = o.CheckLiquidationAt(evt)
	}
	return err
}

// orderIDSet is the set of order ids a matching round has already seen; an order contributes its id, and its
// negated id once it carries an exit. A round holds a handful of orders, so ids live in a slice scanned linearly
// (backed by the caller's stack buffer) and move to a map only beyond orderIDSetLinear entries.
type OrderIDSet struct {
	Ids []int64
	M   map[int64]struct{}
}

const OrderIDSetLinear = 32

func (s *OrderIDSet) add(id int64) {
	if s.M != nil {
		s.M[id] = struct{}{}
		return
	}
	if len(s.Ids) < OrderIDSetLinear {
		s.Ids = append(s.Ids, id)
		return
	}
	s.M = make(map[int64]struct{}, 2*len(s.Ids))
	for _, v := range s.Ids {
		s.M[v] = struct{}{}
	}
	s.M[id] = struct{}{}
	s.Ids = nil
}

func (s *OrderIDSet) Has(id int64) bool {
	if s.M != nil {
		_, ok := s.M[id]
		return ok
	}
	return slices.Contains(s.Ids, id)
}

func (s *OrderIDSet) AddOrder(od *ormo.InOutOrder) {
	s.add(od.ID)
	if od.Exit != nil {
		s.add(-od.ID)
	}
}

func (o *SimBroker) fillPendingOrdersAll(orders []*ormo.InOutOrder, curMap *OrderIDSet, evt *orm.DataSeries) ([]*ormo.InOutOrder, *errs.Error) {
	_, newOrderCount, err := o.FillPendingOrdersPass(orders, evt)
	if err != nil {
		return orders, err
	}
	// 在订单事件回调中可能触发新订单入场
	checkCount := 0
	for newOrderCount > 0 {
		openOds, lock := o.OpenOrders()
		var newOds []*ormo.InOutOrder
		lock.Lock()
		for _, od := range openOds {
			if !(evt == nil || od.Symbol == evt.Symbol()) {
				continue
			}
			if !curMap.Has(od.ID) {
				newOds = append(newOds, od)
				orders = append(orders, od)
				curMap.add(od.ID)
			}
			if od.Exit != nil {
				if !curMap.Has(-od.ID) {
					newOds = append(newOds, od)
					curMap.add(-od.ID)
				}
			}
		}
		lock.Unlock()
		if len(newOds) > 0 {
			// openOds is a map, so its iteration order is not a historical
			// order that frozen replay can preserve.
			o.SortMapOrdersForBacktest(newOds)
			_, newOrderCount, err = o.FillPendingOrdersPass(newOds, evt)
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

func (o *SimBroker) beginSimOrderMatch() {
	if o != nil && o.RuntimeCore != nil {
		o.RuntimeCore.BeginSimOrderMatch()
	}
}

func (o *SimBroker) endSimOrderMatch() int {
	if o != nil && o.RuntimeCore != nil {
		return o.RuntimeCore.EndSimOrderMatch()
	}
	return 0
}

func (o *SimBroker) SortMapOrdersForBacktest(orders []*ormo.InOutOrder) {
	if !o.IsBacktest() || len(orders) < 2 {
		return
	}
	SortOrdersByID(orders)
}

func SortOrdersByID(orders []*ormo.InOutOrder) {
	sort.Slice(orders, func(i, j int) bool {
		return orders[i].ID < orders[j].ID
	})
}

/*
fillPendingOrders
Fills orders waiting for exchange response. Cannot be used for real trading; can be used for backtesting, simulated real trading, etc.
填充等待交易所响应的订单。不可用于实盘；可用于回测、模拟实盘等。
*/
func (o *SimBroker) FillPendingOrders(orders []*ormo.InOutOrder, evt *orm.DataSeries) (int, *errs.Error) {
	affectNum, _, err := o.FillPendingOrdersPass(orders, evt)
	return affectNum, err
}

func (o *SimBroker) peekProtectionMatch(od *ormo.InOutOrder, bar *orm.SeriesOHLCV, tf string) (sim.OHLCProtectionFill, bool) {
	if bar == nil || od == nil {
		return sim.OHLCProtectionFill{}, false
	}
	o.adverseArmTrailing(od, bar, 0)
	sl := od.GetStopLoss()
	_, rung, _ := od.NextTakeProfitRung()
	var tpView *sim.OHLCProtection
	if rung != nil {
		tpView = &sim.OHLCProtection{Price: rung.Price, Limit: rung.Limit}
	} else {
		tpView = ohlcProtectionView(od.GetTakeProfit())
	}
	if sl == nil && tpView == nil {
		return sim.OHLCProtectionFill{}, false
	}
	tfSecs := float64(utils.TFToSecs(tf))
	fill := o.ohlcProfile().MatchProtection(bar, od.Short, ohlcProtectionView(sl), tpView, 0, tfSecs, o.priceNow())
	if !fill.HitSL && !fill.HitTP {
		return fill, false
	}
	return fill, true
}

const (
	actTrigger = 1
	actPending = 2
	actOCO     = 3
)

// barActionItem is one fill planned for the bar being matched; the plan is sorted by fill position before it runs.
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
	// afterRate: an actTrigger queued behind an entry fill only matches the part of the bar after that fill.
	afterRate float64
	// fullBar: the protections of an entry that filled in this bar are matched on the whole bar (adverse policy).
	fullBar bool
}

type ocoKey struct{ symbol, strategy, group string }

func (o *SimBroker) FillPendingOrdersPass(orders []*ormo.InOutOrder, evt *orm.DataSeries) (affectNum int,
	newOrderCount int, resultErr *errs.Error) {
	o.beginSimOrderMatch()
	prevEvt := o.curEvt
	o.curEvt = evt
	defer func() {
		o.curEvt = prevEvt
		newOrderCount = o.endSimOrderMatch()
	}()
	bar := seriesOHLCVCompat(evt)
	var actionsBuf [4]barActionItem
	actions := o.planBarActions(actionsBuf[:0], orders, evt, bar)
	if evt != nil && len(actions) > 1 && !preserveFrozenReplayExecutionOrder(o.ExecutionDeps()) {
		sortBarActions(actions)
	}
	sorted := evt != nil && !preserveFrozenReplayExecutionOrder(o.ExecutionDeps())
	for i := 0; i < len(actions); i++ {
		filled, follow, err := o.runBarAction(&actions[i], orders, evt, bar, sorted)
		if err != nil {
			return 0, 0, err
		}
		affectNum += filled
		if follow != nil {
			// the protections of the entry that just filled go back into the plan at their own position in the bar
			j := i + 1
			for j < len(actions) && compareBarActions(follow, &actions[j]) > 0 {
				j++
			}
			actions = slices.Insert(actions, j, *follow)
		}
	}
	o.expireStaleLimitEntries(orders)
	return affectNum, 0, nil
}

// planBarActions appends the fills of the bar to actions: protections that hit, OCO groups and pending orders
// that match. Orders that do not match are left as they are (a refused entry is rejected here).
func (o *SimBroker) planBarActions(actions []barActionItem, orders []*ormo.InOutOrder, evt *orm.DataSeries, bar *orm.SeriesOHLCV) []barActionItem {
	var handledBuf [2]ocoKey
	handledOCO := handledBuf[:0]
	for origIdx, od := range orders {
		if od == nil || od.Status >= ormo.InOutStatusFullExit {
			continue
		}
		matchTf := o.EffectiveMatchTimeFrame(od, evt)
		if evt != nil && evt.TimeFrame != matchTf {
			continue
		}
		exOrder := getPendingSub(od)
		if exOrder == nil {
			if od.ExitTag == "" && evt != nil {
				if pFill, hit := o.peekProtectionMatch(od, bar, matchTf); hit {
					actions = append(actions, protectionAction(od, origIdx, bar, matchTf, pFill))
				}
			}
			continue
		}
		if o.deferToNextBar(od, exOrder, evt, matchTf) {
			continue
		}
		if evt != nil && evt.EndMS > 0 && evt.EndMS <= exOrder.CreateAt {
			// Created at/after this bar closed (e.g. refine bar ending at the decision bar's close): fill from the next bar.
			continue
		}
		if exOrder.Enter && evt != nil && od.OCOGroup != "" {
			key := ocoKey{od.Symbol, od.Strategy, od.OCOGroup}
			if slices.Contains(handledOCO, key) {
				continue
			}
			handledOCO = append(handledOCO, key)
			actions = o.planOCOAction(actions, od, origIdx, exOrder, evt, bar, matchTf)
			continue
		}
		actions = o.planPendingAction(actions, od, origIdx, exOrder, evt, bar, matchTf)
	}
	return actions
}

// planOCOAction and planPendingAction append to the plan themselves: returning the 120-byte item per order would cost a copy on
// the (common) no-fill path of every order and bar.
func protectionAction(od *ormo.InOutOrder, origIdx int, bar *orm.SeriesOHLCV, matchTf string, pFill sim.OHLCProtectionFill) barActionItem {
	sortMS := pFill.TimeMS
	if !pFill.Ready {
		sortMS = bar.Time
	}
	return barActionItem{
		kind: actTrigger, origIdx: origIdx, od: od, matchTf: matchTf,
		fillMS: sortMS, fillBarRate: pFill.Rate,
	}
}

func (o *SimBroker) planOCOAction(actions []barActionItem, od *ormo.InOutOrder, origIdx int, exOrder *ormo.ExOrder, evt *orm.DataSeries, bar *orm.SeriesOHLCV, matchTf string) []barActionItem {
	odTFSecs := utils.TFToSecs(matchTf)
	odType := o.orderType()
	if exOrder.OrderType != "" {
		odType = exOrder.OrderType
	}
	pFill, _, _ := o.matchPending(od, evt, bar, sim.OHLCOrder{
		OrderType: odType, IsBuy: exOrder.Side == banexg.OdSideBuy,
		Enter: true, Short: od.Short, Price: exOrder.Price,
		Stop: od.Stop, CreateAt: exOrder.CreateAt,
	}, odTFSecs)
	return append(actions, barActionItem{
		kind: actOCO, origIdx: origIdx, od: od, ocoGroup: od.OCOGroup,
		matchTf: matchTf, fillMS: pFill.TimeMS, fillBarRate: pFill.Rate,
	})
}

func (o *SimBroker) planPendingAction(actions []barActionItem, od *ormo.InOutOrder, origIdx int, exOrder *ormo.ExOrder, evt *orm.DataSeries, bar *orm.SeriesOHLCV, matchTf string) []barActionItem {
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
		if o.IsBacktest() {
			price = o.lastBarPrice(int32(od.Sid))
			if price > 0 {
				// the final close of the run (CleanUp) is a market fill at the last price like every forced
				// exit (fillExitNow): it pays the configured slippage, adverse to the order's side
				price = o.ohlcProfile().Slip(price, exOrder.Side == banexg.OdSideBuy)
			}
		} else {
			price = o.priceSafeExp(int32(od.Sid), "", marketstate.Day10MSecs)
		}
		if price < 0 && !nonFiniteFillPrice(price) {
			return actions
		}
	} else {
		fill, matched, refused := o.matchPending(od, evt, bar, sim.OHLCOrder{
			OrderType: odType, IsBuy: exOrder.Side == banexg.OdSideBuy,
			Enter: exOrder.Enter, Short: od.Short, Price: exOrder.Price,
			Stop: od.Stop, CreateAt: exOrder.CreateAt,
		}, odTFSecs)
		if !matched {
			if fill.StopTriggered {
				od.Stop = 0
			}
			if refused != "" && exOrder.Enter {
				// the instrument cannot take the order at all (suspended, close-only): it is rejected
				o.rejectEntry(od, refused, o.priceNow())
			}
			return actions
		}
		price, fillMS, fillBarRate = fill.Price, fill.TimeMS, fill.Rate
		stopTriggered = fill.StopTriggered
	}
	return append(actions, barActionItem{
		kind: actPending, origIdx: origIdx, od: od, exOrder: exOrder, matchTf: matchTf,
		odTFSecs: odTFSecs, price: price, fillMS: fillMS, fillBarRate: fillBarRate, stopTriggered: stopTriggered,
	})
}

// sortBarActions orders the plan by position inside the bar, ties by fill time and then by input order.
func sortBarActions(actions []barActionItem) {
	slices.SortStableFunc(actions, func(a, b barActionItem) int { return compareBarActions(&a, &b) })
}

func compareBarActions(a, b *barActionItem) int {
	if math.Abs(a.fillBarRate-b.fillBarRate) > 1e-12 {
		return cmp.Compare(a.fillBarRate, b.fillBarRate)
	}
	if a.fillMS != b.fillMS {
		return cmp.Compare(a.fillMS, b.fillMS)
	}
	return cmp.Compare(a.origIdx, b.origIdx)
}

// runBarAction executes one planned fill and returns the number of orders it affected. follow is the protection
// fill of an entry that just filled, to be queued at its own position in the bar (nil when it ran at once).
func (o *SimBroker) runBarAction(act *barActionItem, orders []*ormo.InOutOrder, evt *orm.DataSeries, bar *orm.SeriesOHLCV, sorted bool) (int, *barActionItem, *errs.Error) {
	od := act.od
	if od == nil || od.Status >= ormo.InOutStatusFullExit {
		return 0, nil, nil
	}
	switch act.kind {
	case actTrigger:
		if od.ExitTag == "" && getPendingSub(od) == nil {
			defer o.useFullBar(act.fullBar)()
			return 0, nil, o.TryFillTriggers(od, bar, act.matchTf, act.afterRate)
		}
	case actOCO:
		n, err := o.matchOCOPendingGroup(orders, od.Symbol, od.Strategy, act.ocoGroup, evt, bar, evt.TimeFrame)
		return n, nil, err
	case actPending:
		return o.runPendingAction(act, evt, bar, sorted)
	}
	return 0, nil, nil
}

func (o *SimBroker) runPendingAction(act *barActionItem, evt *orm.DataSeries, bar *orm.SeriesOHLCV, sorted bool) (int, *barActionItem, *errs.Error) {
	od := act.od
	if getPendingSub(od) != act.exOrder {
		return 0, nil, nil
	}
	if act.stopTriggered {
		if err := validatePendingFillPrice(od.Symbol, act.price, act.fillMS, bar, act.fillBarRate); err != nil {
			return 0, nil, err
		}
		od.Stop = 0
	}
	var err *errs.Error
	var follow *barActionItem
	if act.exOrder.Enter {
		if bar != nil && (act.stopTriggered || strings.Contains(act.exOrder.OrderType, banexg.OdTypeLimit)) {
			o.paths.noteTriggerEntry(od, bar)
		}
		err = o.fillPendingEnterWithBar(od, act.price, act.fillMS, bar, act.fillBarRate)
		if err == nil && evt != nil {
			// 入场后可能立刻触发止损/止盈
			act.fullBar = o.adverseModeOf(float64(utils.TFToSecs(act.matchTf))) != adverseOff
			restore := o.useFullBar(act.fullBar)
			if follow = o.followProtection(act, od, bar, sorted); follow == nil {
				err = o.TryFillTriggers(od, bar, act.matchTf, act.fillBarRate)
			}
			restore()
		}
	} else {
		err = o.fillPendingExitWithBar(od, act.price, act.fillMS, bar, act.fillBarRate)
	}
	if err != nil {
		return 0, nil, err
	}
	return 1, follow, nil
}

// followProtection plans the protection fill of an order that just entered as an action at its own position in the
// bar, so that its callbacks (a strategy cancelling sibling orders on it) cannot happen before the fills of other
// orders that the price path reaches earlier. nil when there is no protection hit to defer.
func (o *SimBroker) followProtection(act *barActionItem, od *ormo.InOutOrder, bar *orm.SeriesOHLCV, sorted bool) *barActionItem {
	if !sorted || bar == nil || od.Status >= ormo.InOutStatusFullExit || od.ExitTag != "" || getPendingSub(od) != nil {
		return nil
	}
	o.adverseArmTrailing(od, bar, act.fillBarRate)
	tfSecs := float64(utils.TFToSecs(act.matchTf))
	cur, start := bar, 0.0
	after := 0.0
	if o.LegacyIntrabarEnabled() {
		after = act.fillBarRate
	} else if act.fillBarRate > 0 {
		cur, start = o.CutSeriesFromRate(bar, int64(tfSecs*1000), act.fillBarRate), act.fillBarRate
	}
	sl := od.GetStopLoss()
	_, rung, _ := od.NextTakeProfitRung()
	var tpView *sim.OHLCProtection
	if rung != nil {
		tpView = &sim.OHLCProtection{Price: rung.Price, Limit: rung.Limit}
	} else {
		tpView = ohlcProtectionView(od.GetTakeProfit())
	}
	if sl == nil && tpView == nil {
		return nil
	}
	fill := o.ohlcProfile().MatchProtection(cur, od.Short, ohlcProtectionView(sl), tpView, after, tfSecs, o.priceNow())
	rate := fill.Rate
	if start > 0 {
		rate = start + (1-start)*rate
	}
	if adv, ok := o.adverseStopFill(od, sl, tpView, bar, tfSecs, act.fillBarRate, 0, fill); ok {
		fill, rate = adv, adv.Rate
	}
	if !(fill.HitSL || fill.HitTP) || !fill.Ready {
		return nil
	}
	return &barActionItem{
		kind: actTrigger, origIdx: act.origIdx, od: od, matchTf: act.matchTf,
		fillMS: fill.TimeMS, fillBarRate: rate, afterRate: act.fillBarRate, fullBar: act.fullBar,
	}
}

// expireStaleLimitEntries force-exits limit entry orders that have not been executed within their timeout.
// 强制平仓超时未成交的限价入场单
func (o *SimBroker) expireStaleLimitEntries(orders []*ormo.InOutOrder) {
	curMS := o.priceNow()
	for _, od := range orders {
		// An entered order never expires. A limit entry needs its limit price; a pure Stop entry (od.Stop set, no
		// limit) carries a stop-after window only when the strategy asked for StopBars.
		if od.Status > ormo.InOutStatusInit {
			continue
		}
		limitEntry := od.Enter.Price != 0 && strings.Contains(od.Enter.OrderType, banexg.OdTypeLimit)
		pureStop := od.Stop > 0 && od.Enter.Price == 0
		if !limitEntry && !pureStop {
			// Skip other non-limit orders
			// 跳过其他非限价单
			continue
		}
		stopAfter := od.GetInfoInt64(ormo.OdInfoStopAfter)
		if stopAfter > 0 && stopAfter <= curMS {
			err := o.LocalExit(od, stopAfter, core.ExitTagEntExp, od.InitPrice, "reach StopEnterBars", "")
			o.fireOdChange(od, strat.OdChgExitFill)
			if err != nil {
				o.Logger().Error("local exit for StopEnterBars fail", zap.String("key", od.Key()), zap.Error(err))
			}
		}
	}
}

func StopEntryTriggeredWith(isBuy bool, trigger, low, high float64, legacyIntrabar bool) bool {
	return (sim.OHLCProfile{LegacyIntrabar: legacyIntrabar}).StopEntryTriggered(isBuy, trigger, low, high)
}

func (o *SimBroker) CutSeriesFromRate(bar *orm.SeriesOHLCV, tfMSecs int64, rate float64) *orm.SeriesOHLCV {
	return CutSeriesFromRateWithLegacy(bar, tfMSecs, rate, o.LegacyIntrabarEnabled())
}

// adverseArmTrailing (bt_intrabar_policy: adverse) arms a trailing stop whose activation price the bar reaches: the
// trailing stop normally starts only after the bar (UpdateByDataSeries), so a take-profit of the same bar is matched
// as if no pullback could happen on the way to it, although the bar's range allows the price to reach the activation
// price and fall back by the callback right away. The stop is armed at activation price x (1 - callback), the
// worst consistent level; whether the bar reaches it is then matched like any stop-loss, which wins over the
// take-profit of the same bar.
func (o *SimBroker) adverseArmTrailing(od *ormo.InOutOrder, bar *orm.SeriesOHLCV, rate float64) {
	if od == nil || bar == nil || od.Status < ormo.InOutStatusPartEnter || od.Status >= ormo.InOutStatusFullExit ||
		od.GetInfoFloat64(ormo.OdInfoCallbackPct) <= 0 {
		return
	}
	tfSecs := barTFSecs(bar)
	mode := o.adverseModeOf(tfSecs)
	if mode == adverseOff {
		return
	}
	activePrice, ok := adverseTrailingActivation(od, bar)
	if !ok {
		return
	}
	if mode == adverseSub && o.fullBarAfterEntry {
		// an order that entered in this bar: only the sub-bar of its entry is the pessimistic window
		if win := o.adverseEntryWindow(od, bar, tfSecs); win != bar {
			if activePrice, ok = adverseTrailingActivation(od, win); !ok {
				return
			}
		}
	}
	_ = od.UpdateTrailing(activePrice)
}

// adverseTrailingActivation is the activation price to arm the trailing stop of od at when the range of win reaches
// it and a take-profit beyond it, and win does not reach the stop-loss that is already armed.
func adverseTrailingActivation(od *ormo.InOutOrder, win *orm.SeriesOHLCV) (float64, bool) {
	activePrice := od.GetInfoFloat64(ormo.OdInfoActivePrice)
	if activePrice <= 0 || od.Short && win.Low > activePrice || !od.Short && win.High < activePrice {
		return 0, false
	}
	// only the ambiguity between the trailing stop and a take-profit of this bar is resolved: the take-profit lies
	// beyond the activation price and is reached, and the bar does not reach the stop-loss that is already armed.
	var tpPrice float64
	if _, rung, _ := od.NextTakeProfitRung(); rung != nil {
		tpPrice = rung.Price
	} else if tp := od.GetTakeProfit(); tp != nil {
		tpPrice = tp.Price
	}
	if tpPrice <= 0 || od.Short && (win.Low > tpPrice || tpPrice >= activePrice) || !od.Short && (win.High < tpPrice || tpPrice <= activePrice) {
		return 0, false
	}
	if sl := od.GetStopLoss(); sl != nil && sl.Price > 0 && (od.Short && win.High >= sl.Price || !od.Short && win.Low <= sl.Price) {
		return 0, false
	}
	return activePrice, true
}

// useFullBar makes the protections of an entry that just filled be matched against the bar's whole range
// (bt_intrabar_policy: adverse) until the returned function is called.
func (o *SimBroker) useFullBar(on bool) func() {
	prev := o.fullBarAfterEntry
	o.fullBarAfterEntry = on
	return func() { o.fullBarAfterEntry = prev }
}

func (o *SimBroker) withSimFillContext(od *ormo.InOutOrder, fillPrice float64, fillMS int64, bar *orm.SeriesOHLCV, fillBarRate float64, fn func()) {
	if o == nil || !o.IsBacktest() || bar == nil || fillMS <= 0 {
		fn()
		return
	}
	oldClockMS := o.priceNow()
	cbMS := fillMS
	tfMSecs := bar.EndMS - bar.Time
	if tfMSecs <= 0 && bar.TimeFrame != "" {
		tfMSecs = int64(utils.TFToSecs(bar.TimeFrame)) * 1000
	}
	if openMS := sim.OHLCBarOpenMS(bar); fillBarRate > 0 && bar.Time > 0 && tfMSecs > 1000 && cbMS < openMS+1000 {
		cbMS = openMS + 1000
	}
	if cbMS >= oldClockMS {
		fn()
		return
	}
	sid := int32(od.Sid)
	ins := o.instrument(od)
	oldBarPrice := o.lastBarPrice(sid)
	oldBarTime := o.lastBarTime(sid)
	o.setClockMS(cbMS)
	if ins != nil && fillPrice > 0 {
		if o.Prices != nil {
			o.Prices.SetBarPriceAt(cbMS, ins, fillPrice)
		}
	}
	defer func() {
		restoreMS := max(oldClockMS, o.priceNow())
		o.setClockMS(restoreMS)
		if ins != nil && oldBarPrice > 0 && oldBarTime >= cbMS {
			if o.Prices != nil {
				o.Prices.SetBarPriceAt(oldBarTime, ins, oldBarPrice)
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

func (o *SimBroker) FillPendingEnter(od *ormo.InOutOrder, price float64, fillMS int64) *errs.Error {
	return o.fillPendingEnterWithBar(od, price, fillMS, nil, 0)
}

// matchPending matches a working order against the bar. For an instrument with a rule set the match stands
// only if the market allows the fill: the bar trades in a session of the instrument's calendar, the price is
// inside the day's band and not locked at a limit (limit_up / limit_down columns of the row), and the
// instrument is not suspended (status column). A deferred order stays working; refused carries the code of
// an order the instrument cannot take at all.
func (o *SimBroker) matchPending(od *ormo.InOutOrder, evt *orm.DataSeries, bar *orm.SeriesOHLCV, order sim.OHLCOrder, tfSecs int) (fill sim.OHLCFill, matched bool, refused string) {
	profile := o.ohlcProfile()
	_, li, err := o.LedgerInst(od)
	if err != nil || li == nil || evt == nil {
		fill, matched = profile.MatchPending(bar, order, tfSecs, o.backtestNetCost())
		return fill, matched, ""
	}
	fill, matched, verdict, code := profile.MatchPendingGuarded(li.Inst, bar, evt.Values, order, tfSecs, o.backtestNetCost(), marketState(li, evt))
	if verdict == ledger.FillRefused {
		refused = code
	}
	return fill, matched, refused
}

// exitFillAllowed tells whether a protection (stop-loss / take-profit) of od may fill at price in the bar
// being matched: the same market guard as working orders, and the ledger must be able to close the position
// (quantity bought today on a T+1 market is not sellable). A blocked protection stays armed.
func (o *SimBroker) exitFillAllowed(od *ormo.InOutOrder, price float64) bool {
	evt := o.curEvt
	_, li, err := o.LedgerInst(od)
	if err != nil || li == nil {
		return true
	}
	state := ledger.MarketState{}
	if evt != nil {
		state = marketState(li, evt)
		state.LimitUp, state.LimitDown = ledger.BarBand(li.Inst, evt.Values)
	}
	side := ledger.Sell
	if od.Short {
		side = ledger.Buy
	}
	if verdict, _ := li.Inst.GuardFill(side, false, price, state); verdict != ledger.FillAllowed {
		return false
	}
	if rej := o.exitRejection(od, state.Status); rej != nil {
		if od.Reject() != rej.Code {
			o.surfaceReject(od, rej.Code, false)
		}
		return false
	}
	return true
}

// curStatus is the instrument status of the row being matched ("" when the row has none).
func (o *SimBroker) curStatus(od *ormo.InOutOrder) string {
	if evt := o.curEvt; evt != nil && int64(evt.Sid) == od.Sid {
		if s, ok := evt.Values["status"].(string); ok {
			return s
		}
	}
	return ""
}

// rejectEntry cancels an entry the ledger (or the market) refused and surfaces the typed code: on the order
// (Info[OdInfoReject]), to the strategy (OnOrderChange with the closed order) and in the log.
func (o *SimBroker) rejectEntry(od *ormo.InOutOrder, code string, atMS int64) *errs.Error {
	tag := core.ExitTagFatalErr
	if code == ledger.RejectInsufficientFunds {
		tag = core.ExitTagForceExit
	} else {
		o.ZeroAmts[od.Symbol+" "+code]++
	}
	o.surfaceReject(od, code, true)
	err := o.LocalExit(od, atMS, tag, od.InitPrice, "rejected: "+code, "")
	o.fireOdChange(od, strat.OdChgExitFill)
	if code == ledger.RejectInsufficientFunds {
		if evt := o.curEvt; evt != nil {
			o.paths.noteFundsReject(evt.TimeMS)
		}
		o.onLowFunds()
	}
	return err
}

// fillPendingEnterWithBar fills the entry of od at price (in the fed price space; the ledger trades at the
// raw price). The account ledger sizes the order from its stake, checks it against the instrument's rules
// and the account's funds, books the trade and returns quantity and fees; a refusal cancels the order with
// its typed code.
func (o *SimBroker) fillPendingEnterWithBar(od *ormo.InOutOrder, price float64, fillMS int64, bar *orm.SeriesOHLCV, fillBarRate float64) *errs.Error {
	if err := validatePendingFillPrice(od.Symbol, price, fillMS, bar, fillBarRate); err != nil {
		return err
	}
	if p, taker := o.takerLimitFill(od, true, price); taker {
		price = clampToBar(p, bar)
	}
	o.fillTurnover = barTurnover(bar)
	closed, rej, err := o.bookEntry(od, price, fillMS, bar, o.curStatus(od))
	o.fillTurnover = 0
	if err != nil {
		return err
	}
	// the round trips closed by this fill are reported after the entry itself (or its rejection)
	notifyClosed := func() {
		for _, opp := range closed {
			o.notifyExit(opp, opp.Exit.Average, fillMS, bar, fillBarRate)
		}
	}
	if rej != nil {
		if err = o.rejectEntry(od, rej.Code, fillMS); err == nil {
			notifyClosed()
		}
		return err
	}
	o.paths.noteFill(od, bar, price, od.Enter.Filled, true, false)
	exOrder := od.Enter
	// price levels (protections, trailing) live in the fed price space
	entPrice := exOrder.Average
	if w := o.Wallet; w != nil && w.Ledger() != nil {
		if li := w.Ledger().Insts[int32(od.Sid)]; li != nil && li.Factor > 0 {
			entPrice *= li.Factor
		}
	}
	updateTime := fillMS
	exOrder.UpdateAt = updateTime
	if exOrder.CreateAt == 0 {
		exOrder.CreateAt = updateTime
	}
	exOrder.Status = ormo.OdStatusClosed
	od.Status = ormo.InOutStatusFullEnter
	od.DirtyEnter = true
	od.DirtyMain = true
	od.ResolveTakeProfits(entPrice)
	o.cancelOCOSiblings(od, fillMS)
	err = od.UpdateTrailing(entPrice)
	if err != nil {
		return err
	}
	o.withSimFillContext(od, entPrice, fillMS, bar, fillBarRate, func() {
		o.CallBack(od, true)
		o.fireOdChange(od, strat.OdChgEnterFill)
	})
	notifyClosed()
	return nil
}

func (o *SimBroker) matchOCOPendingGroup(orders []*ormo.InOutOrder, symbol, strategy, ocoGroup string,
	evt *orm.DataSeries, bar *orm.SeriesOHLCV, tf string,
) (int, *errs.Error) {
	type ocoCandidate struct {
		od      *ormo.InOutOrder
		matchTf string
		tfSecs  int
		fill    sim.OHLCFill
		matched bool
	}
	var candidatesBuf [4]ocoCandidate
	candidates := candidatesBuf[:0]
	for _, od := range orders {
		if od == nil || od.Status != ormo.InOutStatusInit || od.ExitTag != "" ||
			od.Symbol != symbol || od.Strategy != strategy || od.OCOGroup != ocoGroup {
			continue
		}
		matchTf := o.EffectiveMatchTimeFrame(od, evt)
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
		fill, matched, _ := o.matchPending(od, evt, bar, sim.OHLCOrder{
			OrderType: odType, IsBuy: exOrder.Side == banexg.OdSideBuy,
			Enter: true, Short: od.Short, Price: exOrder.Price,
			Stop: od.Stop, CreateAt: exOrder.CreateAt,
		}, tfSecs)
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
	matchedSides := 0
	for _, c := range candidates {
		if c.matched {
			matchedSides++
		}
	}
	if matchedSides >= 2 {
		o.paths.noteOCOBothReachable(winner.od)
	}
	o.paths.noteTriggerEntry(winner.od, bar)
	err := o.fillPendingEnterWithBar(winner.od, winner.fill.Price, winner.fill.TimeMS, bar, winner.fill.Rate)
	if err != nil {
		return 0, err
	}
	err = o.TryFillTriggers(winner.od, bar, winner.matchTf, winner.fill.Rate)
	if err != nil {
		return 0, err
	}
	return 1, nil
}

func (o *SimBroker) cancelOCOSiblings(od *ormo.InOutOrder, cancelMS int64) {
	if od == nil || od.OCOGroup == "" {
		return
	}
	openOds, lock := o.OpenOrders()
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
	o.SortMapOrdersForBacktest(siblings)
	for _, sib := range siblings {
		if sib.Status != ormo.InOutStatusInit || sib.ExitTag != "" || (sib.Enter != nil && sib.Enter.Filled > 0) {
			continue
		}
		if cancelMS <= 0 {
			cancelMS = o.priceNow()
		}
		err := o.LocalExit(sib, cancelMS, ExitTagOCOCancel, sib.InitPrice, "oco_cancel", "")
		o.fireOdChange(sib, strat.OdChgExitFill)
		if err != nil {
			o.Logger().Error("cancel OCO sibling fail", zap.String("key", sib.Key()), zap.Error(err))
		}
	}
}

func (o *SimBroker) fillPendingExit(od *ormo.InOutOrder, price float64, fillMS int64) *errs.Error {
	return o.fillPendingExitWithBar(od, price, fillMS, nil, 0)
}

// fillPendingExitWithBar fills the exit of od at price (fed price space) through the account ledger, which
// books the closing trade (close-today / close-yesterday legs where the venue has them) and returns the fees.
// When the ledger cannot close the position now (T+N lock, suspension) the exit stays working and fills on
// a later bar; the final close of a run books it as a fact (see SimBroker.forceClose).
func (o *SimBroker) fillPendingExitWithBar(od *ormo.InOutOrder, price float64, fillMS int64, bar *orm.SeriesOHLCV, fillBarRate float64) *errs.Error {
	if err := validatePendingFillPrice(od.Symbol, price, fillMS, bar, fillBarRate); err != nil {
		return err
	}
	exOrder := od.Exit
	if od.Enter.Filled > 0 {
		if p, taker := o.takerLimitFill(od, false, price); taker {
			price = clampToBar(p, bar)
		}
		rej, err := o.bookExit(od, price, fillMS, o.curStatus(od))
		if err != nil {
			return err
		}
		if rej != nil {
			if od.Reject() != rej.Code {
				o.surfaceReject(od, rej.Code, false)
			}
			return nil
		}
		o.paths.noteFill(od, bar, price, od.Exit.Filled, false, false)
	} else {
		exOrder.Price = price
		exOrder.Filled = 0
		exOrder.Average = price
	}
	o.markExited(od, fillMS)
	o.notifyExit(od, price, fillMS, bar, fillBarRate)
	return nil
}

// markExited ends a round trip whose exit is booked (or had nothing to close) at fillMS.
func (o *SimBroker) markExited(od *ormo.InOutOrder, fillMS int64) {
	exOrder := od.Exit
	if od.ExitAt == 0 || exOrder.UpdateAt == 0 || od.Enter.Filled > 0 {
		od.ExitAt = fillMS
	}
	exOrder.UpdateAt = fillMS
	exOrder.CreateAt = fillMS
	exOrder.Status = ormo.OdStatusClosed
	if od.Enter.Status < ormo.OdStatusClosed {
		od.Enter.Status = ormo.OdStatusClosed
		od.DirtyEnter = true
	}
	od.Status = ormo.InOutStatusFullExit
	od.DirtyMain = true
	od.DirtyExit = true
	_ = o.finishOrder(od)
}

// notifyExit tells the manager's owner and the strategy that the exit of od filled.
func (o *SimBroker) notifyExit(od *ormo.InOutOrder, price float64, fillMS int64, bar *orm.SeriesOHLCV, fillBarRate float64) {
	o.withSimFillContext(od, price, fillMS, bar, fillBarRate, func() {
		o.CallBack(od, false)
		o.fireOdChange(od, strat.OdChgExitFill)
	})
}

// triggerScan is the part of the matching bar that TryFillTriggers still has to match. curStartRate is the
// position of curBar's open inside origBar: without the legacy intrabar path the remainder of the bar is matched,
// and the profile reports rates relative to that remainder.
type triggerScan struct {
	origBar, curBar                              *orm.SeriesOHLCV
	tfSecs                                       float64
	tfMSecs                                      int64
	curAfterRate, origProgressRate, curStartRate float64
	rungMS                                       int64 // fill time of the last take-profit rung: the adverse scan starts there
}

// tryFillTriggers matches the protections of od on the part of bar after afterRate. bar is always the complete
// matching bar; fill times and rates are reported relative to it.
func (o *SimBroker) TryFillTriggers(od *ormo.InOutOrder, bar *orm.SeriesOHLCV, tf string,
	afterRate float64,
) *errs.Error {
	if bar == nil || od == nil {
		return nil
	}
	tfSecs := float64(utils.TFToSecs(tf))
	sc := triggerScan{
		origBar: bar, curBar: bar, tfSecs: tfSecs, tfMSecs: int64(tfSecs * 1000),
		curAfterRate: afterRate, origProgressRate: afterRate,
	}
	if !o.LegacyIntrabarEnabled() && afterRate > 0 {
		sc.curBar = o.CutSeriesFromRate(bar, sc.tfMSecs, afterRate)
		sc.curStartRate, sc.curAfterRate = afterRate, 0
	}
	for step := 0; step < 32 && od != nil && od.Status < ormo.InOutStatusFullExit && od.ExitTag == ""; step++ {
		if done, err := o.triggerStep(od, &sc); done {
			return err
		}
	}
	return nil
}

// triggerStep matches the protections once. done=false means a ladder rung filled and matching goes on with the
// rest of the bar; otherwise err is the result of TryFillTriggers.
func (o *SimBroker) triggerStep(od *ormo.InOutOrder, sc *triggerScan) (done bool, err *errs.Error) {
	o.adverseArmTrailing(od, sc.origBar, sc.origProgressRate)
	sl := od.GetStopLoss()
	rungIdx, rung, cutFrac := od.NextTakeProfitRung()
	var tp *ormo.TriggerState
	var tpView *sim.OHLCProtection
	if rung != nil {
		tpView = &sim.OHLCProtection{Price: rung.Price, Limit: rung.Limit}
	} else {
		tp = od.GetTakeProfit()
		tpView = ohlcProtectionView(tp)
	}
	if sl == nil && tpView == nil {
		return true, nil
	}
	profile := o.ohlcProfile()
	fill := profile.MatchProtection(
		sc.curBar, od.Short, ohlcProtectionView(sl), tpView, sc.curAfterRate,
		sc.tfSecs, o.priceNow())
	if fill.Ready && sc.curStartRate > 0 {
		fill.Rate = sc.curStartRate + (1-sc.curStartRate)*fill.Rate
		fill.TimeMS = profile.ProtectionTime(sc.origBar, sc.tfSecs, o.priceNow(), fill.Rate)
	}
	if adv, ok := o.adverseStopFill(od, sl, tpView, sc.origBar, sc.tfSecs, sc.origProgressRate, sc.rungMS, fill); ok {
		fill = adv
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
	if !fill.HitSL && !fill.HitTP {
		return true, nil
	}
	od.DirtyInfo = true
	if !fill.Ready {
		return true, nil
	}
	if !o.exitFillAllowed(od, fill.Price) {
		// the market or the ledger cannot take the exit now: the protection stays armed
		if sl != nil {
			sl.Hit = false
		}
		if rung == nil && tp != nil {
			tp.Hit = false
		}
		return true, nil
	}
	if !fill.HitSL && rung != nil {
		return o.fillTakeProfitRung(od, sc, &fill, &profile, rungIdx, rung, cutFrac)
	}
	return true, o.fillProtection(od, sc, &fill, sl, tp)
}

// exitProtected exits order at the protection fill and reports it through the callbacks.
func (o *SimBroker) exitProtected(target *ormo.InOutOrder, sc *triggerScan, fill *sim.OHLCProtectionFill, exitTag string) *errs.Error {
	err := o.LocalExit(target, fill.TimeMS, exitTag, fill.Price, "", fill.OrderType)
	if err != nil && target.Exit == nil {
		// localExit failed before the exit leg was built; continuing would panic on od.Exit
		return err
	}
	_ = o.finishOrder(target)
	if target.Exit != nil {
		o.paths.noteFill(target, sc.origBar, fill.Price, target.Exit.Filled, false, true)
	}
	o.withSimFillContext(target, fill.Price, fill.TimeMS, sc.origBar, fill.Rate, func() {
		o.CallBack(target, false)
		o.fireOdChange(target, strat.OdChgExitFill)
	})
	return err
}

// fillTakeProfitRung fills a hit rung of the multi-stage take-profit ladder.
func (o *SimBroker) fillTakeProfitRung(od *ormo.InOutOrder, sc *triggerScan, fill *sim.OHLCProtectionFill, profile *sim.OHLCProfile,
	rungIdx int, rung *ormo.TPLadderRung, cutFrac float64) (bool, *errs.Error) {
	exitTag := rung.Tag
	if exitTag == "" {
		exitTag = core.ExitTagTakeProfit
	}
	moveBE := rung.MoveSLToBreakeven
	od.CompleteTakeProfitRung(rungIdx)
	isPartial := cutFrac > 0 && cutFrac < 0.99 && od.Enter != nil && od.Enter.Amount*(1-cutFrac) > core.AmtDust
	var part *ormo.InOutOrder
	if isPartial {
		if part = o.CutOrder(od, cutFrac, 0); part == nil {
			// the rung's share is below what the instrument can trade: the rung is done without a fill
			if moveBE {
				od.TightenSLToBreakeven(0)
			}
			return false, nil
		}
		isPartial = part != od
	}
	if !isPartial {
		return true, o.exitProtected(od, sc, fill, exitTag)
	}
	clearSplitPartProtections(part)
	if moveBE {
		od.TightenSLToBreakeven(0)
	}
	if err := od.Save(o.ctx()); err != nil {
		o.Logger().Error("save cutPart parent order fail", zap.String("key", od.Key()), zap.Error(err))
	}
	if err := o.exitProtected(part, sc, fill, exitTag); err != nil {
		return true, err
	}
	sc.rungMS = fill.TimeMS
	if o.LegacyIntrabarEnabled() {
		sc.curAfterRate = fill.Rate
	} else {
		sc.origProgressRate = profile.MarketRate(sc.origBar, fill.TriggerPrice, od.Short, true, sc.origProgressRate)
		sc.curBar = o.CutSeriesFromRate(sc.origBar, sc.tfMSecs, sc.origProgressRate)
		sc.curStartRate, sc.curAfterRate = sc.origProgressRate, 0
	}
	return false, nil
}

// fillProtection fills a hit stop-loss or single take-profit, cutting a part off when its rate is partial.
func (o *SimBroker) fillProtection(od *ormo.InOutOrder, sc *triggerScan, fill *sim.OHLCProtectionFill, sl, tp *ormo.TriggerState) *errs.Error {
	hitSL := fill.HitSL
	var amtRate float64
	var exitTag string
	if hitSL {
		amtRate = sl.Rate
		if sl.Tag != "" {
			exitTag = sl.Tag
		} else {
			exitTag = core.ExitTagStopLoss
			if o.stopExitIsGain(od, fill.CandidatePrice) {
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
	var part *ormo.InOutOrder
	if amtRate > 0 && amtRate <= 0.99 {
		part = o.CutOrder(od, amtRate, 0)
	}
	if part != nil && part != od {
		// Partial withdrawal
		// 部分退出
		clearSplitPartProtections(part)
		if sl != nil && sl.Hit {
			od.ReleaseReviewStop() // a stop of a review that closed its part is used up
			_ = od.SetStopLoss(nil)
		} else {
			_ = od.SetTakeProfit(nil)
		}
		if err := od.Save(o.ctx()); err != nil {
			o.Logger().Error("save cutPart parent order fail", zap.String("key", od.Key()), zap.Error(err))
		}
		targetOd = part
	}
	if hitSL && fill.HitTP {
		targetOd.SetInfo(ormo.OdInfoSLTP, "yes")
		o.paths.noteBothReachable(targetOd)
	}
	return o.exitProtected(targetOd, sc, fill, exitTag)
}

func clearSplitPartProtections(part *ormo.InOutOrder) {
	if part == nil {
		return
	}
	part.SetInfo(ormo.OdInfoStopLoss, nil)
	part.ReleaseReviewStop()
	part.SetInfo(ormo.OdInfoTakeProfit, nil)
	part.SetInfo(ormo.OdInfoTakeProfits, nil)
	part.SetInfo(ormo.OdInfoCallbackPct, nil)
	part.SetInfo(ormo.OdInfoActivePrice, nil)
	part.SetInfo(ormo.OdInfoTrailingBest, nil)
	part.SetInfo(ormo.OdInfoTrailingID, nil)
	part.SetInfo(ormo.OdInfoLocalTrailing, nil)
}

func ohlcProtectionView(trigger *ormo.TriggerState) *sim.OHLCProtection {
	if trigger == nil {
		return nil
	}
	return &sim.OHLCProtection{Price: trigger.Price, Limit: trigger.Limit, Hit: trigger.Hit, Crossed: trigger.Crossed}
}

func (o *SimBroker) onLowFunds() {
	// If the balance is insufficient and there are no orders entered, the backtest will be terminated early.
	// 如果余额不足，且没有入场的订单，则提前终止回测
	if state := o.OrderState(); state != nil && state.OpenNum(o.Account, ormo.InOutStatusPartEnter) > 0 {
		return
	}
	// an account without equity cannot open anything any more; one that cannot be valued is left running
	wallets := o.WalletsForOrder()
	if value, known := wallets.Equity(); known && value <= 0 {
		o.Logger().Warn("wallet low funds, no open orders, stop backTest..")
		if o.StopBacktest != nil {
			o.StopBacktest()
		} else if stopAll := o.stopAll(); stopAll != nil {
			stopAll()
		}
		o.setBotRunning(false)
	}
}

func (o *SimBroker) OnEnvEnd(evt *orm.DataSeries) *errs.Error {
	err := o.exitAndFill(&strat.ExitReq{
		Tag:  core.ExitTagEnvEnd,
		Dirt: core.OdDirtBoth,
	}, evt, true)
	return err
}

// setClockMS moves the manager's runtime clock; a manager without a clock has no time to move.
func (o *SimBroker) setClockMS(timeMS int64) {
	if o != nil && o.Clock != nil {
		o.Clock.SetTimeMS(timeMS)
	}
}

// cleanUpAt applies the same complete cleanup path used at the end of a
// backtest, but at an explicit historical cutoff.
func (o *SimBroker) CleanUpAt(atMS int64) *errs.Error {
	if atMS <= 0 {
		return errs.NewMsg(core.ErrBadConfig, "historical cleanup cutoff is invalid: %d", atMS)
	}
	oldMS := o.priceNow()
	oldNoEnter, hadNoEnter := o.noEnterUntilFor(o.Account)
	o.setClockMS(atMS)
	defer func() {
		o.setClockMS(oldMS)
		if hadNoEnter {
			o.setNoEnterUntil(o.Account, oldNoEnter)
		} else {
			o.setNoEnterUntil(o.Account, 0)
		}
	}()
	return o.CleanUp()
}

// CloseBacktestOrdersAt closes typed-runtime positions at a
// historical boundary without consulting the order-manager registry.
func CloseBacktestOrdersAt(state *biz.TradingState, account string, atMS int64) *errs.Error {
	return closeBacktestOrdersAt(state, account, atMS)
}

func closeBacktestOrdersAt(state *biz.TradingState, account string, atMS int64) *errs.Error {
	mgr, ok := biz.GetOdMgr(state, account).(accountpkg.PositionCloser)
	if !ok {
		return errs.NewMsg(core.ErrRunTime, "backtest order manager is not local")
	}
	return mgr.CleanUpAt(atMS)
}

func (o *SimBroker) exitAndFill(req *strat.ExitReq, evt *orm.DataSeries, noEnter bool) *errs.Error {
	pairs := ""
	if evt != nil {
		pairs = evt.Symbol()
	}
	orders, err := o.ExitOpenOrders(pairs, req)
	if err != nil {
		return err
	}
	if len(orders) > 0 {
		var odMap OrderIDSet
		for _, od := range orders {
			odMap.AddOrder(od)
		}
		backUntil := int64(0)
		if noEnter {
			backUntil, _ = o.noEnterUntilFor(o.Account)
			o.setNoEnterUntil(o.Account, o.priceNow()+72*3600*1000)
		}
		_, err = o.fillPendingOrdersAll(orders, &odMap, evt)
		if noEnter {
			o.setNoEnterUntil(o.Account, backUntil)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (o *SimBroker) ExitAndFill(orders []*ormo.InOutOrder, req *strat.ExitReq) *errs.Error {
	for _, od := range orders {
		_, err := o.exitOrder(od, req)
		if err != nil {
			return err
		}
	}
	for _, od := range orders {
		if err := o.fillExitNow(od, req); err != nil {
			return err
		}
	}
	return nil
}

// fillExitNow fills the pending exit of od at the last bar price of its instrument.
func (o *SimBroker) fillExitNow(od *ormo.InOutOrder, req *strat.ExitReq) *errs.Error {
	timeMS := o.priceNow()
	{
		var price float64
		if o.IsBacktest() {
			price = o.lastBarPrice(int32(od.Sid))
		} else {
			price = o.priceExp(int32(od.Sid), "", marketstate.Day10MSecs)
		}
		if price < 0 {
			return errs.NewMsg(core.ErrRunTime, "no historical price for %s", od.Symbol)
		}
		if o.IsBacktest() && price > 0 {
			price = o.applyExitPolicy(od, req, price)
			// 053: forced exits (data gap, bot_stop, force) are market fills and pay the slippage too; a long
			// exit sells (adverse = lower), a short exit buys (adverse = higher)
			price = o.ohlcProfile().Slip(price, od.Short)
		}
		fillMS := timeMS
		if o.IsBacktest() && (req.Tag == ExitTagDelist || req.Tag == ExitTagDataGap) {
			// 066: the fill time of a delist / data-gap exit is the time of the symbol's last valid bar, not
			// the current (or backtest end) clock: funding, holding span and margin release follow it
			if last := o.lastBarTime(int32(od.Sid)); last > 0 && last < fillMS {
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

func (o *SimBroker) CleanUp() *errs.Error {
	if w := o.Wallet; w != nil && w.Ledger() != nil {
		// settlement events up to the end of the run come before the final close
		if err := w.Ledger().Advance(o.priceNow()); err != nil {
			return errs.New(core.ErrRunTime, err)
		}
	}
	if err := o.ExitDelisted(); err != nil {
		return err
	}
	// the final close: what the rules would not let go now (T+N locks) is still closed
	wasForce := o.forceClose
	o.forceClose = true
	defer func() { o.forceClose = wasForce }()
	exitReq := &strat.ExitReq{
		Tag:   core.ExitTagBotStop,
		Dirt:  core.OdDirtBoth,
		Force: true,
	}
	openOds, lock := o.OpenOrders()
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
	openOdList := ExecutionOpenOrders(openOds, o.ExecutionDeps())
	lock.Unlock()
	if len(openOdList) > 0 {
		exitOds := make([]*ormo.InOutOrder, 0, len(openOdList))
		var odMap OrderIDSet
		var iod *ormo.InOutOrder
		for _, od := range openOdList {
			iod, err = o.exitOrder(od, exitReq)
			if err != nil {
				break
			}
			exitOds = append(exitOds, iod)
			odMap.AddOrder(iod)
		}
		if err == nil {
			o.setNoEnterUntil(o.Account, o.priceNow()+72*3600*1000)
			_, err = o.fillPendingOrdersAll(exitOds, &odMap, nil)
		}
	}
	if err != nil {
		return err
	}
	if len(o.ZeroAmts) > 0 {
		o.Logger().Warn("prec amount to zero", zap.Any("times", o.ZeroAmts))
	}
	lock.Lock()
	openNum := len(openOds)
	lock.Unlock()
	if openNum > 0 {
		return errs.NewMsg(core.ErrRunTime, "cleanup incomplete: %d open orders", openNum)
	}
	if w := o.Wallet; w != nil && w.Ledger() != nil {
		// every order is closed, so the ledger must hold no position: one left has no order to close it
		if left := w.Ledger().OpenPositions(); len(left) > 0 {
			return errs.NewMsg(core.ErrRunTime, "cleanup incomplete: ledger positions without orders: %s", strings.Join(left, ", "))
		}
	}
	// Filter unfilled orders
	// 过滤未入场订单
	state := o.OrderState()
	if state == nil {
		return errs.NewMsg(core.ErrRunTime, "runtime order state is required for cleanup")
	}
	state.FilterUnfilledHistoricalOrders()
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

func (o *SimBroker) SimMarketPrice(bar *orm.SeriesOHLCV, rate float64) float64 {
	return SimMarketPriceWithLegacy(bar, rate, o.LegacyIntrabarEnabled())
}

func (o *SimBroker) SimMarketRate(bar *orm.SeriesOHLCV, price float64, isBuy, isTrigger bool, minRate float64) float64 {
	return SimMarketRateWithLegacy(bar, price, isBuy, isTrigger, minRate, o.LegacyIntrabarEnabled())
}

func SimMarketPriceWithLegacy(bar *orm.SeriesOHLCV, rate float64, legacyIntrabar bool) float64 {
	start, _, _ := (sim.OHLCProfile{LegacyIntrabar: legacyIntrabar}).PriceRange(bar, rate)
	return start
}

func CutSeriesFromRateWithLegacy(bar *orm.SeriesOHLCV, tfMSecs int64, rate float64, legacyIntrabar bool) *orm.SeriesOHLCV {
	return (sim.OHLCProfile{LegacyIntrabar: legacyIntrabar}).CutBar(bar, tfMSecs, rate)
}

func SimMarketRateWithLegacy(bar *orm.SeriesOHLCV, price float64, isBuy, isTrigger bool, minRate float64, legacyIntrabar bool) float64 {
	return (sim.OHLCProfile{LegacyIntrabar: legacyIntrabar}).MarketRate(bar, price, isBuy, isTrigger, minRate)
}

func makeLocalAfterEnter(o *SimBroker) FuncHandleIOrder {
	return func(order *ormo.InOutOrder) *errs.Error {
		// 伪时间增加1，避免同时多个订单下单key相同导致钱包扣除错误
		if !o.IsBacktest() {
			return nil
		}
		if o.Clock != nil {
			o.Clock.AdvanceMS(1)
		}
		return nil
	}
}

// ohlcProfile builds the backtest matching profile (intrabar path + 053 slippage) from this runtime's config.
func (o *SimBroker) ohlcProfile() sim.OHLCProfile {
	p := sim.OHLCProfile{LegacyIntrabar: o.LegacyIntrabarEnabled()}
	if !o.IsBacktest() {
		return p
	}
	p.SlippageBps = o.RuntimeCfg.SlippageBps
	return p
}

// stopExitIsGain reports whether a stop exit at candidatePrice (fed price space; v0.9.7 used the same price) is
// not a loss: the price result in the order's direction minus entry and exit fees, as v0.9.7's ProfitRate. Ledger
// funding and income are excluded, and the order's profit fields are left untouched.
func (o *SimBroker) stopExitIsGain(od *ormo.InOutOrder, candidatePrice float64) bool {
	gross := od.CalcProfit(o.rawOf(od, candidatePrice))
	if gross == math.MaxFloat64 {
		return false
	}
	fee := func(x *ormo.ExOrder) float64 {
		if x == nil || math.IsNaN(x.FeeQuote) || math.IsInf(x.FeeQuote, 0) {
			return 0
		}
		return x.FeeQuote
	}
	return gross-fee(od.Enter)-fee(od.Exit) >= 0
}

// rawOf converts a price of the fed price space to the raw price of the order's instrument.
func (o *SimBroker) rawOf(od *ormo.InOutOrder, price float64) float64 {
	if w := o.Wallet; w != nil && w.Ledger() != nil {
		return w.Ledger().Insts[int32(od.Sid)].RawPrice(price)
	}
	return price
}

// clampToBar keeps a slipped taker fill price inside the bar's range.
func clampToBar(price float64, bar *orm.SeriesOHLCV) float64 {
	if bar == nil || bar.High <= 0 {
		return price
	}
	return min(max(price, bar.Low), bar.High)
}

// What ai_advice.review.apply asks the order manager in a replay (engine.ReviewBook): the broker holds the orders
// themselves, so only the smallest lot needs the market.

var _ engine.ReviewBook = (*SimBroker)(nil)

// ExitPending reports whether an exit of the order has not filled yet.
func (o *SimBroker) ExitPending(od *ormo.InOutOrder) bool {
	return od.Exit != nil && od.Exit.Amount-od.Exit.Filled > core.AmtDust
}

// MinLot is the smallest amount the market takes an order of.
func (o *SimBroker) MinLot(od *ormo.InOutOrder, price float64) float64 {
	ins := o.instrument(od)
	if ins == nil {
		return 0
	}
	venue := o.ExchangeFor(ins)
	if venue == nil {
		return 0
	}
	market, err := venue.GetMarket(ins.Symbol)
	if err != nil || market == nil {
		return 0
	}
	least := market.Limits.Amount.Min
	size := market.ContractSize
	if size <= 0 {
		size = 1
	}
	if !ins.Inverse && price > 0 {
		least = max(least, market.Limits.Cost.Min/(price*size))
	}
	return least
}

// LatestPrice is unknown in a replay: a review applies at the close of the bar.
func (o *SimBroker) LatestPrice(*ormo.InOutOrder) float64 { return 0 }

// SetReviewStop sets the stop, which the broker holds as soon as it is set.
func (o *SimBroker) SetReviewStop(od *ormo.InOutOrder, stop *ormo.ExitTrigger, price float64) error {
	if err := od.SetExitTrigger(ormo.OdInfoStopLoss, stop, price); err != nil {
		return err
	}
	return nil
}
