package strat

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
)

// What the runtime knows about the contracts of a continuous instrument, for the roll of a position: the last raw
// bar seen of each contract (price, price band, status) and the typed refusals of the order manager. Both are
// plain observations; the roll state machine (biz/roll_state.go) decides with them.

// RollClose is the payload of EvtRollClose: one step of the close of the old leg of a roll that did not end in a
// plain fill.
type RollClose struct {
	// Stage: RollStageDeferred (the close did not go through on this bar and is retried on the next), RollStageForced
	// (back-test: the retry bound ran out and the position was closed at the old contract's last known price) or
	// RollStageFailed (the close was abandoned, the position stays on the old contract).
	Stage   string
	Reason  string // rule.Reason / venue_* / roll_* code of the cause
	Try     int    // failed attempts so far, this one included
	Bars    int    // attempts allowed after the first (markets.<label>.roll.close_retry_bars)
	OrderID int64  // the old leg
	From    string // old contract symbol
	To      string // new contract symbol
	Tag     string // entry tag of the rolled order
	Short   bool
	Qty     float64 // quantity still open on the old contract
}

// Stages of RollClose.
const (
	RollStageDeferred = "deferred"
	RollStageForced   = "forced"
	RollStageFailed   = "failed"
)

// NotifyRollClose queues EvtRollClose for the job; the strategy gets it with the next delivery point of the job,
// in the order it happened relative to the other queued events.
func (e JobEngine) NotifyRollClose(roll *RollClose) {
	s := e.job
	if s == nil || roll == nil {
		return
	}
	c := *roll
	s.queueEvent(&Event{Kind: EvtRollClose, TimeMS: s.jobState().nowMS(), Roll: &c})
}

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

// FlushEvents delivers the events queued for the job (rejections, roll close steps) now; the bar loop does the
// same at its delivery points.
func (e JobEngine) FlushEvents() { s := e.job; s.flushEvents() }
