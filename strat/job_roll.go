package strat

import (
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
)

// Continuous futures. A strategy runs on a continuous instrument (Instrument.Combined): its bars, indicators and
// signals are those of the contract in effect, stitched through the roll table. Orders, positions, fills and the
// ledger always live on actual contracts at raw prices: the contract in effect is StratJob.Mapped, an order
// opened by the job lives on it and remembers the continuous instrument as its signal source
// (ormo.InOutOrder.SignalSid), which is what the job owns it by. At a roll (orm.AdjEventRoll) the mapping moves to
// the new contract before the price levels of the job are rescaled and EvtContractRoll is delivered.

// mappedContract is the contract a continuous series trades from atMS.
type mappedContract struct {
	ins  *orm.Instrument
	atMS int64
}

// NoteMapped records that the continuous instrument sid trades from contract ins since atMS. A note older than
// the recorded one is ignored: the replay of a warm-up window after a roll reads bars of earlier contracts.
func (s *State) NoteMapped(sid int32, ins *orm.Instrument, atMS int64) {
	if s == nil || sid <= 0 || ins == nil {
		return
	}
	s.mappedMu.Lock()
	if s.mapped == nil {
		s.mapped = make(map[int32]mappedContract)
	}
	if cur, ok := s.mapped[sid]; !ok || atMS >= cur.atMS {
		s.mapped[sid] = mappedContract{ins: ins, atMS: atMS}
	}
	s.mappedMu.Unlock()
}

// NoteBar records the contract a bar of a continuous series was read from (the segment of the roll table in
// DataSeries.Adj). Bars of other instruments and bars without a segment change nothing.
func (s *State) NoteBar(bar *orm.DataSeries) {
	if s == nil || bar == nil || bar.Ins == nil || !bar.Ins.Combined || bar.Adj == nil || bar.Adj.Instrument == nil {
		return
	}
	s.NoteMapped(bar.Ins.ID, bar.Adj.Instrument, bar.TimeMS)
}

// MappedOf returns the contract a continuous instrument trades from now, nil when it is not known.
func (s *State) MappedOf(sid int32) *orm.Instrument {
	if s == nil {
		return nil
	}
	s.mappedMu.RLock()
	defer s.mappedMu.RUnlock()
	return s.mapped[sid].ins
}

// Continuous reports whether the job runs on a continuous instrument.
func (s *StratJob) Continuous() bool {
	return s != nil && s.Ins != nil && s.Ins.Combined
}

// Mapped returns the instrument the job's orders live on: the actual contract in effect for a continuous
// instrument (nil until the first bar or roll told which), the job's own instrument otherwise.
func (s *StratJob) Mapped() *orm.Instrument {
	if s == nil || s.Ins == nil {
		return nil
	}
	if !s.Ins.Combined {
		return s.Ins
	}
	return s.jobState().MappedOf(s.Ins.ID)
}

// RollPolicy is the policy of the job's strategy at a contract roll: config.RollPolicyAuto (default),
// RollPolicyManual or RollPolicyCloseOnly.
func (s *StratJob) RollPolicy() string {
	if s == nil || s.Strat == nil {
		return config.RollPolicyAuto
	}
	return config.RollPolicyOf(s.Strat.Policy)
}

// ContractSymbols lists the symbols of the contracts the job holds orders on, the one in effect first.
func (s *StratJob) ContractSymbols() []string {
	if s == nil || s.Ins == nil {
		return nil
	}
	var out []string
	if m := s.Mapped(); m != nil {
		out = append(out, m.Symbol)
	}
	if !s.Continuous() {
		return out
	}
	state := s.executionState()
	state.mu.Lock()
	defer state.mu.Unlock()
	for _, list := range [][]*ormo.InOutOrder{s.LongOrders, s.ShortOrders} {
		for _, od := range list {
			if od != nil && !slices.Contains(out, od.Symbol) {
				out = append(out, od.Symbol)
			}
		}
	}
	return out
}

// OrderLists returns copies of the job's open long and short order lists, read under the job's order lock.
func (s *StratJob) OrderLists() (long, short []*ormo.InOutOrder) {
	state := s.executionState()
	state.mu.Lock()
	defer state.mu.Unlock()
	return append([]*ormo.InOutOrder(nil), s.LongOrders...), append([]*ormo.InOutOrder(nil), s.ShortOrders...)
}

// OrdersOn returns the job's open orders that live on the contract with symbol.
func (s *StratJob) OrdersOn(symbol string) []*ormo.InOutOrder {
	var out []*ormo.InOutOrder
	state := s.executionState()
	state.mu.Lock()
	defer state.mu.Unlock()
	for _, list := range [][]*ormo.InOutOrder{s.LongOrders, s.ShortOrders} {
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
func (s *StratJob) RollEntry(od *ormo.InOutOrder, qty, priceRatio float64) *errs.Error {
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
	s.Eng().HoldRollEntry(req)
	return nil
}

// TakeRollEntries moves the held roll entries into the job's entry requests and reports whether there were any;
// the order manager then places them with ProcessOrders.
func (e JobEngine) TakeRollEntries() bool {
	s := e.job
	if s == nil {
		return false
	}
	state := s.executionState()
	state.mu.Lock()
	defer state.mu.Unlock()
	if len(s.rollEntries) == 0 {
		return false
	}
	for _, req := range s.rollEntries {
		s.Entrys = append(s.Entrys, req)
		s.OrderNum++
	}
	s.rollEntries = nil
	return true
}
