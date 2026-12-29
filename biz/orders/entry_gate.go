package orders

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/refusal"
	"github.com/banbox/banexg/log"
	"github.com/sasha-s/go-deadlock"
	"go.uber.org/zap"
)

// entryGate is the entry-admission core: the account limits, the per-bar simultaneous-open counters and the
// pair / account entry bans a new entry request must pass. SimBroker embeds it; the account-owned bridges
// (Hub, Shared, time-series admission) build one on their own to apply the same rules to committed counts.
// live is fixed at construction and only turns on the operator-facing warnings of a live account.
type EntryGate struct {
	Account     string
	BarMS       int64
	simulOpen   int // Simultaneously open number in the current bar
	simulOpenSt map[string]int
	Clock       *btime.ClockState
	RuntimeCore *core.State
	WalletDeps  *biz.RuntimeDeps
	RuntimeCfg  runtimeOrderConfig
	live        bool
}

// newEntryGate builds the gate of one account from the runtime it serves.
func newEntryGate(deps *biz.RuntimeDeps, account string) EntryGate {
	return EntryGate{Account: account, Clock: deps.Clock, RuntimeCore: deps.Core, WalletDeps: deps,
		RuntimeCfg: MakeRuntimeOrderConfig(deps, account), live: deps.Core != nil && deps.Core.IsLive()}
}

func (o *EntryGate) Logger() *zap.Logger {
	if o == nil {
		return (*biz.RuntimeDeps)(nil).Logger()
	}
	return o.WalletDeps.Logger()
}

func (o *EntryGate) maxOpenOrders() int {
	if o == nil {
		return 0
	}
	if o.RuntimeCfg.accountMaxOpenOrders > 0 {
		return o.RuntimeCfg.accountMaxOpenOrders
	}
	return o.RuntimeCfg.maxOpenOrders
}

func (o *EntryGate) maxSimulOpen() int {
	if o == nil {
		return 0
	}
	return o.RuntimeCfg.maxSimulOpen
}

func (o *EntryGate) accountLeverage() float64 {
	if o == nil || o.RuntimeCfg.accountLeverage == 0 {
		return 1 // An omitted leverage must not cause infinite margin requirements.
	}
	return o.RuntimeCfg.accountLeverage
}

// priceNow is the time of the manager's clock, 0 without a clock.
func (o *EntryGate) priceNow() int64 {
	if o != nil && o.Clock != nil {
		return o.Clock.TimeMS()
	}
	return 0
}

// runMode is the run mode of the bound core state; ok is false without one.
func (o *EntryGate) runMode() (mode core.Mode, ok bool) {
	if o == nil || o.RuntimeCore == nil {
		return core.ModeOther, false
	}
	return o.RuntimeCore.Mode(), true
}

func (o *EntryGate) PairIsBanned(pair int32, nowMS int64) bool {
	if o == nil || o.RuntimeCore == nil {
		return false
	}
	return o.RuntimeCore.IsPairBanned(pair, nowMS)
}

func (o *EntryGate) noEnterUntilFor(account string) (int64, bool) {
	if o == nil || o.RuntimeCore == nil {
		return 0, false
	}
	return o.RuntimeCore.NoEnterUntilFor(account)
}

func (o *EntryGate) OrderState() *ormo.OrderState {
	if o == nil {
		return nil
	}
	return o.WalletDeps.Orders
}

// openOrders returns the open orders of the manager's runtime order state.
// Without an order state it returns an empty map with its own lock.
func (o *EntryGate) OpenOrders() (map[int64]*ormo.InOutOrder, *deadlock.Mutex) {
	if state := o.OrderState(); state != nil {
		return state.GetOpenODs(o.Account)
	}
	return map[int64]*ormo.InOutOrder{}, &deadlock.Mutex{}
}

func (o *EntryGate) allowOrderEnter(exs *orm.Instrument, tf string, enters []*strat.EnterReq) ([]*strat.EnterReq, map[string]int) {
	return o.allowOrderEnterObserved(exs, tf, enters, nil)
}

func (o *EntryGate) allowOrderEnterObserved(exs *orm.Instrument, tf string, enters []*strat.EnterReq, reject func(*strat.EnterReq, string)) ([]*strat.EnterReq, map[string]int) {
	openOds, lock := o.OpenOrders()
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
func (o *EntryGate) allowOrderEnterWithCounts(exs *orm.Instrument, tf string, enters []*strat.EnterReq, openNum int, stratOdNum map[string]int, policies map[string]*config.RunPolicyConfig, barStopMS int64, reject func(*strat.EnterReq, string)) ([]*strat.EnterReq, map[string]int) {
	curMS := o.priceNow()
	rawNum := len(enters)
	if rec, ok := o.refusalRecorder(); ok {
		reject = o.recordRefusals(rec, exs, tf, curMS, reject)
	}
	if o.PairIsBanned(exs.ID, curMS) {
		rejectEntries(reject, enters, refusal.PairBanned)
		return nil, map[string]int{"BanPair": rawNum}
	}
	if mode, ok := o.runMode(); ok && mode == core.ModeOther {
		rejectEntries(reject, enters, refusal.NoOrderMode)
		// Does not involve order mode, prohibit opening orders
		// 不涉及订单模式，禁止开单
		return nil, map[string]int{"NoOrderMode": rawNum}
	}
	pairZapField := zap.String("pair", exs.Symbol)
	stopUntil, _ := o.noEnterUntilFor(o.Account)
	if curMS < stopUntil {
		rejectEntries(reject, enters, refusal.EntryDisabled)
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
	rejectEntries(reject, enters[len(allowed):], refusal.MaxOpenOrders)
	enters = allowed
	if maxSimulOpen := o.maxSimulOpen(); len(enters) > 0 && maxSimulOpen > 0 {
		allowed = o.checkOrderNum(enters, o.simulOpen, maxSimulOpen, "max_simul_open")
		rejectEntries(reject, enters[len(allowed):], refusal.MaxSimulOpen)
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
		// global PairStrats map. Missing metadata must not turn an
		// otherwise valid request into a nil-pointer panic; common account and
		// strategy-name limits above still apply.
		var pol *config.RunPolicyConfig
		var stgy *strat.TradeStrat
		if o.WalletDeps.Strategies != nil {
			stgy = o.WalletDeps.Strategies.Get(exs.ID, req.StratName)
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
					reject(req, refusal.StrategyMaxOpen)
				}
				skipNum += 1
				continue
			}
			if pol.MaxSimulOpen > 0 && simulNum >= pol.MaxSimulOpen {
				if reject != nil {
					reject(req, refusal.StrategyMaxSimulOpen)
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

func (o *EntryGate) refusalRecorder() (refusal.Recorder, bool) {
	if o == nil || o.WalletDeps == nil || o.WalletDeps.Strategies == nil {
		return nil, false
	}
	rec := refusal.Recorder(o.WalletDeps.Strategies)
	return rec, rec.RecordsRefusals()
}

// recordRefusals adds the dashboard record to a reject callback (which may be nil).
func (o *EntryGate) recordRefusals(rec refusal.Recorder, exs *orm.Instrument, tf string, atMS int64,
	next func(*strat.EnterReq, string)) func(*strat.EnterReq, string) {
	return func(req *strat.EnterReq, reason string) {
		if next != nil {
			next(req, reason)
		}
		if req.Tag != core.EnterTagUserOpen {
			rec.NoteRefusal(refusal.Refusal{TimeMS: atMS, Account: o.Account, Pair: exs.Symbol, Strategy: req.StratName,
				TimeFrame: tf, Short: req.Short, Tag: req.Tag, Code: reason})
		}
	}
}

func (o *EntryGate) addAccFailOpens(tag string, num int) {
	if num <= 0 {
		return
	}
	if o != nil && o.WalletDeps.Strategies != nil {
		o.WalletDeps.Strategies.AddAccFailOpens(o.Account, tag, num)
	}
}

func (o *EntryGate) checkOrderNum(enters []*strat.EnterReq, oldNum, maxNum int, tag string) []*strat.EnterReq {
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
