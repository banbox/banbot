package strat

import (
	"slices"
	"strconv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
)

// Continuous futures. A strategy runs on a continuous instrument (Instrument.Combined): its bars, indicators and
// signals are those of the contract in effect, stitched through the roll table. Orders, positions, fills and the
// ledger always live on actual contracts at raw prices: the contract in effect is StratJob.Facts().Mapped, an order
// opened by the job lives on it and remembers the continuous instrument as its signal source
// (ormo.InOutOrder.SignalSid), which is what the job owns it by. At a roll (orm.AdjEventRoll) the mapping moves to
// the new contract before the price levels of the job are rescaled and EvtContractRoll is delivered.

// Continuous reports whether the job runs on a continuous instrument.
func (v JobFacts) Continuous() bool {
	s := v.j
	return s != nil && s.Ins != nil && s.Ins.Combined
}

// Mapped returns the instrument the job's orders live on: the actual contract in effect for a continuous
// instrument (nil until the first bar or roll told which), the job's own instrument otherwise.
func (v JobFacts) Mapped() *orm.Instrument {
	s := v.j
	if s == nil || s.Ins == nil {
		return nil
	}
	if !s.Ins.Combined {
		return s.Ins
	}
	if h := s.host(); h != nil {
		return h.MappedOf(s.Ins.ID)
	}
	return nil
}

// RollPolicy is the policy of the job's strategy at a contract roll: config.RollPolicyAuto (default),
// RollPolicyManual or RollPolicyCloseOnly.
func (v JobFacts) RollPolicy() string {
	s := v.j
	if s == nil || s.Strat == nil {
		return config.RollPolicyAuto
	}
	return config.RollPolicyOf(s.Strat.Policy)
}

// ContractSymbols lists the symbols of the contracts the job holds orders on, the one in effect first.
func (v JobFacts) ContractSymbols() []string {
	s := v.j
	if s == nil || s.Ins == nil {
		return nil
	}
	var out []string
	if m := s.Facts().Mapped(); m != nil {
		out = append(out, m.Symbol)
	}
	if !s.Facts().Continuous() {
		return out
	}
	state := s.executionState()
	state.Mu.Lock()
	defer state.Mu.Unlock()
	for _, list := range [][]*ormo.InOutOrder{s.longOrders, s.shortOrders} {
		for _, od := range list {
			if od != nil && !slices.Contains(out, od.Symbol) {
				out = append(out, od.Symbol)
			}
		}
	}
	return out
}

// Lists returns copies of the job's open long and short order lists, read under the job's order lock.
func (v JobOrders) Lists() (long, short []*ormo.InOutOrder) {
	s := v.j
	state := s.executionState()
	state.Mu.Lock()
	defer state.Mu.Unlock()
	return append([]*ormo.InOutOrder(nil), s.longOrders...), append([]*ormo.InOutOrder(nil), s.shortOrders...)
}

// On returns the job's open orders that live on the contract with symbol.
func (v JobOrders) On(symbol string) []*ormo.InOutOrder {
	s := v.j
	var out []*ormo.InOutOrder
	state := s.executionState()
	state.Mu.Lock()
	defer state.Mu.Unlock()
	for _, list := range [][]*ormo.InOutOrder{s.longOrders, s.shortOrders} {
		for _, od := range list {
			if od != nil && od.Symbol == symbol && od.Status < ormo.InOutStatusFullExit {
				out = append(out, od)
			}
		}
	}
	return out
}

// RollEntry prepares the entry that continues a position closed at a roll on the new contract (Mapped): same
// direction and quantity, the entry tag of the order, its protective levels converted to the new contract's price
// level by priceRatio (new price / old price). The entry is held until the first bar of the new contract has
// priced it (TakeRollEntries), then goes through the normal admission (lot, minimum quantity, price limit, funds):
// a refusal is delivered to the strategy as EvtOrderRejected with the entry's Tag, the old leg stays closed.
func (v JobOrders) RollEntry(od *ormo.InOutOrder, qty, priceRatio float64) *errs.Error {
	s := v.j
	if s == nil || od == nil || !(qty > 0) {
		return nil
	}
	// the command identity is the old leg's: a roll replayed after a restart cannot place the entry twice
	req := &EnterReq{Tag: od.EnterTag, Short: od.Short, Amount: qty, Leverage: od.Leverage, StratName: s.Strat.Name, Rolled: true,
		CommandID: RollEntryCommandID(od.ID)}
	if sl := od.GetStopLoss(); sl != nil && sl.Price > 0 && priceRatio > 0 {
		req.StopLoss = sl.Price * priceRatio
	}
	if tp := od.GetTakeProfit(); tp != nil && tp.Price > 0 && priceRatio > 0 {
		req.TakeProfit = tp.Price * priceRatio
	}
	if s.passRollAdvice(req) {
		JobEngine{s}.HoldRollEntry(req)
	}
	return nil
}

// RollEntryCommandID is the command identity of the entry leg that continues the order orderID at a roll
// (StratJob.Orders().RollEntry). It is derived from the old leg alone, so an order manager that persists commands (the Hub)
// answers a replayed roll with the entry it already holds instead of a second one.
func RollEntryCommandID(orderID int64) string {
	return "roll-enter-" + strconv.FormatInt(orderID, 10)
}

// RollExitCommandID is the command identity of the exit of the old leg orderID at a roll or an expiry guard exit
// (tag is core.ExitTagRoll / core.ExitTagExpiryGuard).
func RollExitCommandID(tag string, orderID int64) string {
	return tag + "-exit-" + strconv.FormatInt(orderID, 10)
}

// RollEntryRequest builds the entry that continues a position on the contract in effect: same direction, quantity
// and entry tag, the protective levels of the old leg (raw prices of the old contract) converted by ratio. It is
// what StratJob.Orders().RollEntry holds, for callers that rebuild a roll from a record (a restart).
func RollEntryRequest(strategy string, orderID int64, tag string, short bool, qty, leverage, stopLoss, takeProfit, ratio float64) *EnterReq {
	req := &EnterReq{Tag: tag, Short: short, Amount: qty, Leverage: leverage, StratName: strategy, Rolled: true, CommandID: RollEntryCommandID(orderID)}
	if stopLoss > 0 && ratio > 0 {
		req.StopLoss = stopLoss * ratio
	}
	if takeProfit > 0 && ratio > 0 {
		req.TakeProfit = takeProfit * ratio
	}
	return req
}
