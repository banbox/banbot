package strat

import (
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// The advice gate lets a judgement made outside the strategy (a model's market posture) stand between an entry
// request and the order queue. It sees a new entry after every check of openOrder, once, and can only let it pass,
// make it smaller or refuse it. It never raises a size, never changes a price, a stop, the leverage or the instrument,
// and never makes an order. Exits, stops, liquidation and halts do not ask it, so they work the same whatever it says
// and also when it says nothing. Without a bound gate every entry is what it would be without this file.

// Reasons of entries the advice gate refused (Rejection.Reason, State.RejectCounts).
const (
	RejectAdviceDirection = "advice_direction"  // the posture does not allow new positions of this side
	RejectAdviceStale     = "advice_stale"      // no posture is in force
	RejectAdviceCooldown  = "advice_cooldown"   // ai_advice.review closed an order of this side lately
	RejectAdviceScaleZero = "advice_scale_zero" // the posture allows the side at size zero
	RejectAdviceMiss      = "advice_miss"       // backtest: the recording does not cover this time
	RejectAdviceInvalid   = "advice_invalid"    // the gate gave no usable answer
)

// AdviceView is the market posture a strategy can read. It is a copy: nothing in it can change the gate.
type AdviceView struct {
	Active                bool // a posture is in force; without one nothing new may be opened
	AllowLong, AllowShort bool
	Scale                 float64 // fraction of the size of a new position, [0,1]
	Confidence            float64 // [0,1]
	VisibleMS, ExpiresMS  int64   // in force from VisibleMS until before ExpiresMS
}

// Gate is what the posture says about a new entry of a side.
func (v AdviceView) Gate(short bool) AdviceGate {
	switch {
	case !v.Active:
		return AdviceGate{Act: AdviceBlock, Reason: RejectAdviceStale}
	case short && !v.AllowShort, !short && !v.AllowLong:
		return AdviceGate{Act: AdviceBlock, Reason: RejectAdviceDirection}
	case v.Scale == 0:
		return AdviceGate{Act: AdviceBlock, Reason: RejectAdviceScaleZero}
	case v.Scale == 1:
		return AdviceGate{Act: AdvicePass, Ratio: 1}
	}
	return AdviceGate{Act: AdviceScale, Ratio: v.Scale}
}

// AdviceAct is what happens to an entry. The zero value is no answer and refuses the entry.
type AdviceAct uint8

const (
	AdvicePass  AdviceAct = iota + 1 // queue the entry as it is; Ratio must be exactly 1
	AdviceScale                      // multiply its size by Ratio
	AdviceBlock                      // refuse it with Reason
	// AdviceHold is reserved for a review of single orders and refuses the entry. It is not a way to wait for an
	// answer: a held request has no identity, expiry, cancellation or second check of price and size here.
	AdviceHold
)

// AdviceGate is the answer of the gate to one entry.
type AdviceGate struct {
	Act      AdviceAct
	Ratio    float64 // AdvicePass: 1; AdviceScale: [0,1]; anything else refuses the entry
	Reason   string  // AdviceBlock: stable code
	RecordID string  // decision record behind the answer, "" when no posture covers the entry
	EntryID  string  // name the port gives this entry, to learn the order it becomes (engine.AdviceOrderObserver); "" is none
}

// AdviceEntry is the resolved entry the gate decides on. A caller always learns whether there is a stop price: 0 is
// not a price. A trailing stop without a stop price has HasStop false and EnterReq.CallbackPct set.
type AdviceEntry struct {
	Price     float64
	StopPrice float64 // 0 without HasStop
	HasStop   bool
	Proposal  string // ticket of the AI proposal the entry was made from, "" for every other entry
}

// AdviceHost is an optional extension of Host. A host without it has no gate.
type AdviceHost interface {
	// GateEntry is asked once per new entry, after sizing and before queueing. It must not change req.
	GateEntry(job *StratJob, req *EnterReq, at AdviceEntry) AdviceGate
	// AdviceView is the posture that is applied to the job; ok is false when none is, which includes shadow mode.
	AdviceView(job *StratJob) (v AdviceView, ok bool)
	// NoteScaledRefusal counts an entry that was refused for its size after the gate had shrunk it.
	NoteScaledRefusal(reason string)
}

// Advice returns the market posture applied to this job. ok is false when advice is off or only recorded (shadow) and
// during warm-up: trade as usual then. ok with Active false means that new entries are being refused.
func (f JobFacts) Advice() (v AdviceView, ok bool) {
	h, has := f.j.host().(AdviceHost)
	if !has || f.j.IsWarmUp() {
		return AdviceView{}, false
	}
	return h.AdviceView(f.j)
}

// passAdvice asks the gate about a complete entry request, shrinks it when told to, and reports whether it may be
// queued. A refusal goes the way of every other one (rejectEntry).
func (s *StratJob) passAdvice(req *EnterReq, price float64) bool {
	req.adviceEntry = "" // a request the strategy sends a second time still has the one of the first
	h, ok := s.host().(AdviceHost)
	if !ok || s.IsWarmUp() {
		return true
	}
	gate := h.GateEntry(s, req, AdviceEntry{Price: price, StopPrice: req.StopLoss, HasStop: req.StopLoss > 0, Proposal: req.proposal})
	reason, qty := gate.Reason, 0.0
	switch {
	case gate.Ratio == 1 && (gate.Act == AdvicePass || gate.Act == AdviceScale):
		req.adviceEntry = gate.EntryID
		req.advised = gate.Act == AdviceScale || gate.RecordID != ""
		return true
	case gate.Act == AdviceScale && gate.Ratio == 0:
		reason = RejectAdviceScaleZero
	case gate.Act == AdviceScale && gate.Ratio > 0 && gate.Ratio < 1:
		amount, cost := req.Amount*gate.Ratio, req.LegalCost*gate.Ratio
		if amount == 0 && req.Amount > 0 || cost == 0 && req.LegalCost > 0 || amount == 0 && cost == 0 {
			// rounded to nothing: a request without a size would be read as one of the default size
			reason = RejectAdviceScaleZero
			break
		}
		req.Amount, req.LegalCost = amount, cost
		req.advised, req.capAmount, req.capCost = true, amount, cost
		if reason, qty = s.probeEntry(req, price); reason == "" {
			req.adviceEntry = gate.EntryID
			return true
		}
		h.NoteScaledRefusal(reason)
	case gate.Act != AdviceBlock || reason == "":
		reason = RejectAdviceInvalid
	}
	msg := ""
	if gate.RecordID != "" {
		msg = "advice record " + gate.RecordID
	}
	req.adviceRecord = gate.RecordID
	s.rejectEntry(req, reason, qty, price, msg)
	req.adviceRecord = ""
	return false
}

// AdviceCap is what the order manager holds an entry to, whatever the strategy writes to the order or its info
// afterwards. ok is true when the gate decided on the entry by a posture: its side must stay the one of the request.
// amount and cost are the size left to an entry the gate shrank, both 0 when it did not.
func (q *EnterReq) AdviceCap() (amount, cost float64, ok bool) {
	return q.capAmount, q.capCost, q.advised
}

// AdviceEntryID is the name the advice port gave the entry, "" for an entry it did not name. It is no part of the
// request a command is made of.
func (q *EnterReq) AdviceEntryID() string { return q.adviceEntry }

// passRollAdvice asks the gate about a RollEntry the strategy itself called: which order and what size it continues is
// the strategy's word. The rolls the engine makes hold their entry through JobEngine and are not asked.
func (s *StratJob) passRollAdvice(req *EnterReq) bool {
	side := banexg.OdSideBuy
	if req.Short {
		side = banexg.OdSideSell
	}
	return s.passAdvice(req, s.currentPrice(side))
}

// SubmitManualEnter submits an entry a person placed or approved. It is checked like every other entry, except that
// the advice gate is not asked. The origin is this call, not a field of the request, so a strategy cannot claim it.
func (e JobEngine) SubmitManualEnter(req *EnterReq) *errs.Error {
	return e.job.submitEntryFrom(req, true)
}
