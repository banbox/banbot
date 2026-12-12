package biz

import (
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/log"
	"github.com/sasha-s/go-deadlock"
	"go.uber.org/zap"
)

// entryGate is the entry-admission core: the account limits, the per-bar simultaneous-open counters and the
// pair / account entry bans a new entry request must pass. SimBroker embeds it; the account-owned bridges
// (Hub, Shared, time-series admission) build one on their own to apply the same rules to committed counts.
// live is fixed at construction and only turns on the operator-facing warnings of a live account.
type entryGate struct {
	Account     string
	BarMS       int64
	simulOpen   int // Simultaneously open number in the current bar
	simulOpenSt map[string]int
	clock       *btime.ClockState
	runtimeCore *core.State
	walletDeps  *RuntimeDeps
	runtimeCfg  runtimeOrderConfig
	live        bool
}

// newEntryGate builds the gate of one account from the runtime it serves.
func newEntryGate(deps *RuntimeDeps, account string) entryGate {
	return entryGate{Account: account, clock: deps.Clock, runtimeCore: deps.Core, walletDeps: deps,
		runtimeCfg: makeRuntimeOrderConfig(deps, account), live: deps.Core != nil && deps.Core.IsLive()}
}

func (o *entryGate) Logger() *zap.Logger {
	if o == nil {
		return (*RuntimeDeps)(nil).Logger()
	}
	return o.walletDeps.Logger()
}

func (o *entryGate) maxOpenOrders() int {
	if o == nil {
		return 0
	}
	if o.runtimeCfg.accountMaxOpenOrders > 0 {
		return o.runtimeCfg.accountMaxOpenOrders
	}
	return o.runtimeCfg.maxOpenOrders
}

func (o *entryGate) maxSimulOpen() int {
	if o == nil {
		return 0
	}
	return o.runtimeCfg.maxSimulOpen
}

func (o *entryGate) accountLeverage() float64 {
	if o == nil || o.runtimeCfg.accountLeverage == 0 {
		return 1 // An omitted leverage must not cause infinite margin requirements.
	}
	return o.runtimeCfg.accountLeverage
}

// priceNow is the time of the manager's clock, 0 without a clock.
func (o *entryGate) priceNow() int64 {
	if o != nil && o.clock != nil {
		return o.clock.TimeMS()
	}
	return 0
}

// runMode is the run mode of the bound core state; ok is false without one.
func (o *entryGate) runMode() (mode core.Mode, ok bool) {
	if o == nil || o.runtimeCore == nil {
		return core.ModeOther, false
	}
	return o.runtimeCore.Mode(), true
}

func (o *entryGate) pairIsBanned(pair int32, nowMS int64) bool {
	if o == nil || o.runtimeCore == nil {
		return false
	}
	return o.runtimeCore.IsPairBanned(pair, nowMS)
}

func (o *entryGate) noEnterUntilFor(account string) (int64, bool) {
	if o == nil || o.runtimeCore == nil {
		return 0, false
	}
	return o.runtimeCore.NoEnterUntilFor(account)
}

func (o *entryGate) orderState() *ormo.OrderState {
	if o == nil {
		return nil
	}
	return o.walletDeps.Orders
}

// openOrders returns the open orders of the manager's runtime order state.
// Without an order state it returns an empty map with its own lock.
func (o *entryGate) openOrders() (map[int64]*ormo.InOutOrder, *deadlock.Mutex) {
	if state := o.orderState(); state != nil {
		return state.GetOpenODs(o.Account)
	}
	return map[int64]*ormo.InOutOrder{}, &deadlock.Mutex{}
}

func (o *entryGate) allowOrderEnter(exs *orm.Instrument, tf string, enters []*strat.EnterReq) ([]*strat.EnterReq, map[string]int) {
	return o.allowOrderEnterObserved(exs, tf, enters, nil)
}

func (o *entryGate) allowOrderEnterObserved(exs *orm.Instrument, tf string, enters []*strat.EnterReq, reject func(*strat.EnterReq, string)) ([]*strat.EnterReq, map[string]int) {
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
func (o *entryGate) allowOrderEnterWithCounts(exs *orm.Instrument, tf string, enters []*strat.EnterReq, openNum int, stratOdNum map[string]int, policies map[string]*config.RunPolicyConfig, barStopMS int64, reject func(*strat.EnterReq, string)) ([]*strat.EnterReq, map[string]int) {
	curMS := o.priceNow()
	rawNum := len(enters)
	if o.pairIsBanned(exs.ID, curMS) {
		rejectEntries(reject, enters, "pair_banned")
		return nil, map[string]int{"BanPair": rawNum}
	}
	if mode, ok := o.runMode(); ok && mode == core.ModeOther {
		rejectEntries(reject, enters, "no_order_mode")
		// Does not involve order mode, prohibit opening orders
		// 不涉及订单模式，禁止开单
		return nil, map[string]int{"NoOrderMode": rawNum}
	}
	pairZapField := zap.String("pair", exs.Symbol)
	stopUntil, _ := o.noEnterUntilFor(o.Account)
	if curMS < stopUntil {
		rejectEntries(reject, enters, "account_entry_disabled")
		if o.live {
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

func (o *entryGate) addAccFailOpens(tag string, num int) {
	if num <= 0 {
		return
	}
	if o != nil && o.walletDeps.Strategies != nil {
		o.walletDeps.Strategies.AddAccFailOpens(o.Account, tag, num)
	}
}

func (o *entryGate) checkOrderNum(enters []*strat.EnterReq, oldNum, maxNum int, tag string) []*strat.EnterReq {
	return checkOrderNumWithLive(enters, oldNum, maxNum, tag, o.live)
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
