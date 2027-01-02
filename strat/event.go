package strat

import (
	"sync"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
)

// EventKind is the kind of an Event delivered to TradeStrat.OnEvent.
type EventKind uint8

const (
	EvtSessionOpen   EventKind = iota + 1 // the trading day opens (first bar-forming session of the day starts)
	EvtSessionClose                       // the trading day closed (last bar-forming session ended)
	EvtDayRoll                            // a new trading day of the instrument's calendar began
	EvtCorpAction                         // split / dividend: price levels were rescaled, history is replayed next
	EvtContractRoll                       // a continuous contract rolled to the next contract
	EvtSuspend                            // the instrument became suspended
	EvtResume                             // the instrument trades again
	EvtOrderRejected                      // an entry or exit was refused; see Event.Reject
	EvtRollClose                          // the old leg of a contract roll was deferred, forced or abandoned; see Event.Roll
)

var eventKindNames = [...]string{"", "session_open", "session_close", "day_roll", "corp_action", "contract_roll",
	"suspend", "resume", "order_rejected", "roll_close"}

// String is a stable snake_case name.
func (k EventKind) String() string {
	if int(k) < len(eventKindNames) {
		return eventKindNames[k]
	}
	return "unknown"
}

// Typed rejection reasons that do not come from a rule set. The rest are rule.Reason codes
// (below_lot, below_min_qty, below_min_notional, no_short, not_sellable, exceeds_sellable, suspended,
// close_only, limit_up, limit_down, bad_input).
const (
	RejectFXUnavailable     = rule.CodeFXUnavailable     // the base currency cannot be converted to the settlement currency
	RejectValueUnavailable  = rule.CodeValueUnavailable  // the account cannot be valued (missing mark or rate)
	RejectInsufficientFunds = rule.CodeInsufficientFunds // the account cannot pay for the order
	RejectRoundsToZero      = rule.CodeRoundsToZero      // the sized quantity is zero
	RejectBadTrigger        = rule.CodeBadTrigger        // the stop-loss/take-profit is on the wrong side of the price
)

// Rejection says why an entry or exit was refused. Delivered with EvtOrderRejected and counted by reason.
type Rejection struct {
	Reason  string  // typed code, see the Reject* constants and rule.Reason.String
	Enter   bool    // true: an entry was refused, false: an exit
	Short   bool    // direction of the order
	Tag     string  // entry tag of the request or order
	OrderID int64   // 0 when the request was refused before an order existed
	Cost    float64 // requested cost in the account base currency, 0 when sized by quantity
	Qty     float64 // requested or sized quantity, 0 when unknown
	Price   float64 // reference price of the check, 0 when unknown
	Msg     string  // optional detail
}

// Event is what TradeStrat.OnEvent receives. Events are delivered in the same order and with the same content
// in back-test and live, never for warm-up bars (Warmup is always false). Per bar of the job the order is:
// queued rejections, EvtDayRoll, EvtSessionOpen, EvtSuspend/EvtResume, then the bar callback
// (OnData/OnBar), then EvtSessionClose; EvtCorpAction and EvtContractRoll arrive before the bar that crosses
// the ex-date or roll, after the price levels were rescaled.
type Event struct {
	Kind   EventKind
	TimeMS int64 // boundary instant (session open/close, day start), else the clock when it happened
	// Day is the trading day (YYYYMMDD of the instrument's calendar) of session and day events.
	Day    int32
	Warmup bool
	// Corp is the adjustment event of EvtCorpAction and EvtContractRoll (ratios, corporate actions, contracts).
	Corp *orm.AdjEvent
	// Reject describes EvtOrderRejected.
	Reject *Rejection
	// Roll describes EvtRollClose.
	Roll *RollClose
}

// jobEvents is the per-job event queue and the bar-driven tracker of day, session and status.
type jobEvents struct {
	mu    sync.Mutex
	queue []*Event
	// tracker state: updated by every main bar, warm-up bars included, so a warm-up never causes an event
	day       int32 // trading day of the last bar
	openedDay int32 // day whose open was delivered
	closedDay int32 // day whose close was delivered
	suspended bool
	factor    float64 // adjustment factor of the last bar (bar price = raw price x factor)
}

// emit hands one event to the strategy.
func (s *StratJob) emit(evt *Event) {
	if s == nil || s.Strat == nil || s.Strat.OnEvent == nil || evt == nil {
		return
	}
	evt.Warmup = false
	s.Strat.OnEvent(s, evt)
}

func (s *StratJob) wantsEvents() bool {
	if s == nil {
		return false
	}
	if f := s.flags.Load(); f&jobFlagBound != 0 {
		return f&jobFlagEvents != 0
	}
	return s.Strat != nil && s.Strat.OnEvent != nil // before the first event the flags are not yet known
}

// queueEvent keeps an event produced outside the bar callbacks (a rejection) until the next delivery point.
func (s *StratJob) queueEvent(evt *Event) {
	if !s.wantsEvents() {
		return
	}
	s.ev.mu.Lock()
	s.ev.queue = append(s.ev.queue, evt)
	s.ev.mu.Unlock()
}

// flushEvents delivers the queued events in order.
func (s *StratJob) flushEvents() {
	if !s.wantsEvents() {
		return
	}
	for {
		s.ev.mu.Lock()
		if len(s.ev.queue) == 0 {
			s.ev.mu.Unlock()
			return
		}
		evt := s.ev.queue[0]
		s.ev.queue[0] = nil
		s.ev.queue = s.ev.queue[1:]
		s.ev.mu.Unlock()
		s.emit(evt)
	}
}

// barEndMS is the end of a main bar of the job.
func (s *StratJob) barEndMS(bar *orm.DataSeries) int64 {
	if bar.EndMS > bar.TimeMS {
		return bar.EndMS
	}
	if s.Env != nil && s.Env.TimeStop > bar.TimeMS {
		return s.Env.TimeStop
	}
	return bar.TimeMS
}

// dayBounds returns the open and the close of a trading day: the start of its first and the end of its last
// bar-forming session (regular and night). ok is false for a day the calendar does not list.
func dayBounds(cal *calendar.Calendar, date int32) (openMS, closeMS int64, ok bool) {
	day, found := cal.Day(date)
	if !found {
		return 0, 0, false
	}
	for _, ses := range day.Sessions {
		if ses.Kind != calendar.KindRegular && ses.Kind != calendar.KindNight {
			continue
		}
		if !ok || ses.Start < openMS {
			openMS = ses.Start
		}
		if !ok || ses.End > closeMS {
			closeMS = ses.End
		}
		ok = true
	}
	return openMS, closeMS, ok
}

// BeforeBar is the delivery point before the job's main bar callback (OnData / OnBar). The runtime calls it
// for every main bar of the job, warm-up bars included: those only advance the tracker. It delivers, in
// order, the rejections queued since the last bar, EvtDayRoll and EvtSessionOpen when the bar starts a new
// trading day, EvtSuspend / EvtResume when the instrument status of the bar changed, and the answer to a
// waiting AI proposal (OnProposal).
func (e JobEngine) BeforeBar(bar *orm.DataSeries) {
	s := e.job
	if s == nil || bar == nil {
		return
	}
	s.ev.factor = bar.AdjFactor()
	if s.wantsEvents() {
		s.deliverBarEvents(bar)
	}
	// after the events, so that a waiting proposal is the last thing before the bar callback
	if s.Strat != nil && s.Strat.OnProposal != nil {
		s.proposalBar(bar.TimeMS, s.ev.factor, bar.IsWarmUp)
	}
}

func (s *StratJob) deliverBarEvents(bar *orm.DataSeries) {
	deliver := !bar.IsWarmUp
	if deliver {
		s.flushEvents()
	}
	end := s.barEndMS(bar)
	cal := s.Facts().Cal()
	ev := &s.ev
	if day, ok := cal.TradingDay(end - 1); ok && day != ev.day {
		ev.day = day
		open, _, found := dayBounds(cal, day)
		if deliver {
			dayStart := end
			if found {
				dayStart = open
			}
			s.emit(&Event{Kind: EvtDayRoll, TimeMS: dayStart, Day: day})
		}
		if !cal.Is24x7() && ev.openedDay != day {
			ev.openedDay = day
			if found && deliver {
				s.emit(&Event{Kind: EvtSessionOpen, TimeMS: open, Day: day})
			}
		}
	}
	status, _ := bar.Values["status"].(string)
	if susp := status == rule.StatusSuspended; susp != ev.suspended {
		ev.suspended = susp
		if deliver {
			kind := EvtResume
			if susp {
				kind = EvtSuspend
			}
			s.emit(&Event{Kind: kind, TimeMS: end, Day: ev.day})
		}
	}
}

// AfterBar is the delivery point after the job's main bar callback: EvtSessionClose once the bar reaches the
// close of the trading day.
func (e JobEngine) AfterBar(bar *orm.DataSeries) {
	s := e.job
	if !s.wantsEvents() || bar == nil {
		return
	}
	ev := &s.ev
	if ev.day == 0 || ev.closedDay == ev.day {
		return
	}
	cal := s.Facts().Cal()
	if cal.Is24x7() {
		return
	}
	_, closeMS, ok := dayBounds(cal, ev.day)
	if !ok || s.barEndMS(bar) < closeMS {
		return
	}
	ev.closedDay = ev.day
	if !bar.IsWarmUp {
		s.emit(&Event{Kind: EvtSessionClose, TimeMS: closeMS, Day: ev.day})
	}
}

// deliverAdjEvent hands a data-layer adjustment event to the job: queued rejections first, so that the order
// of events follows the order in which they happened.
func (s *StratJob) deliverAdjEvent(adj *orm.AdjEvent) {
	if !s.wantsEvents() || adj == nil || adj.Warmup {
		return
	}
	s.flushEvents()
	kind := EvtCorpAction
	if adj.Kind == orm.AdjEventRoll {
		kind = EvtContractRoll
	}
	s.emit(&Event{Kind: kind, TimeMS: adj.TimeMS, Corp: adj})
}

// rejectEntry refuses an entry request of the job during OpenOrder: counted and queued as EvtOrderRejected.
func (s *StratJob) rejectEntry(req *EnterReq, reason string, qty, price float64, msg string) {
	if s.IsWarmUp() {
		return // a warm-up places no orders: nothing is refused, nothing is delivered
	}
	req.refusal = reason
	s.noteRefusal(req, reason, msg)
	if h := s.host(); h != nil {
		h.CountReject(s.Ins.Symbol, reason)
	}
	s.queueEvent(&Event{Kind: EvtOrderRejected, TimeMS: s.NowMS(), Reject: &Rejection{Reason: reason, Enter: true,
		Short: req.Short, Tag: req.Tag, Cost: req.LegalCost, Qty: qty, Price: price, Msg: msg}})
}

// rejectExitTrigger refuses the protective exit of one order (CloseOrders turned into a stop-loss): counted and
// queued as EvtOrderRejected, the other orders go on.
func (s *StratJob) rejectExitTrigger(req *ExitReq, od *ormo.InOutOrder, err *errs.Error) {
	if s.IsWarmUp() {
		return
	}
	if h := s.host(); h != nil {
		h.CountReject(s.Ins.Symbol, RejectBadTrigger)
	}
	s.queueEvent(&Event{Kind: EvtOrderRejected, TimeMS: s.NowMS(), Reject: &Rejection{Reason: RejectBadTrigger,
		Short: od.Short, Tag: req.Tag, OrderID: od.ID, Price: req.Limit, Msg: err.Short()}})
}
