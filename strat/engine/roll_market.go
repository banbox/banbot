package engine

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
)

// What the runtime knows about the contracts of a continuous instrument, for the roll of a position: the last raw
// bar seen of each contract (price, price band, status) and the typed refusals of the order manager. Both are
// plain observations; the roll state machine (biz/roll_state.go) decides with them.

// FnRejectObserver sees every refusal reported through NotifyOrderRejected (enter=false: an exit).
type FnRejectObserver func(account string, od *ormo.InOutOrder, code string, enter bool)

// AddRejectObserver registers an observer of refusals; the roll state machine uses it to learn why the close of
// an old leg was refused. Observers run on the reporting goroutine and must not block.
func (s *State) AddRejectObserver(fn FnRejectObserver) {
	if s == nil || fn == nil {
		return
	}
	s.rejectObsMu.Lock()
	s.rejectObs = append(s.rejectObs, fn)
	s.rejectObsMu.Unlock()
}

func (s *State) observeReject(account string, od *ormo.InOutOrder, code string, enter bool) {
	s.rejectObsMu.RLock()
	obs := s.rejectObs
	s.rejectObsMu.RUnlock()
	for _, fn := range obs {
		fn(account, od, code, enter)
	}
}

// ContractQuote is what the last raw bar of a contract said: its close, the day's price band (0 = unknown), the
// status ("" = tradable) and the bar's time.
type ContractQuote struct {
	TimeMS             int64
	Close              float64
	LimitUp, LimitDown float64
	Status             string
}

// NoteContractBar records the facts of a raw bar of a contract (bar.Ins is the contract). Warm-up bars are
// ignored; an older bar never replaces a newer one.
func (s *State) NoteContractBar(bar *orm.DataSeries) {
	if s == nil || bar == nil || bar.Ins == nil || bar.IsWarmUp {
		return
	}
	closeVal, err := bar.CloseValue()
	if err != nil {
		return
	}
	q := ContractQuote{TimeMS: bar.TimeMS, Close: closeVal}
	q.LimitUp, q.LimitDown = valueFloat(bar.Values["limit_up"]), valueFloat(bar.Values["limit_down"])
	if st, ok := bar.Values["status"].(string); ok {
		q.Status = st
	}
	s.mappedMu.Lock()
	if s.contractQuotes == nil {
		s.contractQuotes = make(map[string]ContractQuote)
	}
	if cur, ok := s.contractQuotes[bar.Ins.Symbol]; !ok || bar.TimeMS >= cur.TimeMS {
		s.contractQuotes[bar.Ins.Symbol] = q
	}
	s.mappedMu.Unlock()
}

// ContractQuoteOf returns the last noted facts of the contract with symbol.
func (s *State) ContractQuoteOf(symbol string) (ContractQuote, bool) {
	if s == nil {
		return ContractQuote{}, false
	}
	s.mappedMu.RLock()
	defer s.mappedMu.RUnlock()
	q, ok := s.contractQuotes[symbol]
	return q, ok
}

func valueFloat(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case float32:
		return float64(n)
	case int64:
		return float64(n)
	case int:
		return float64(n)
	}
	return 0
}
