package strat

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
	s.queueEvent(&Event{Kind: EvtRollClose, TimeMS: s.NowMS(), Roll: &c})
}

// FlushEvents delivers the events queued for the job (rejections, roll close steps) now; the bar loop does the
// same at its delivery points.
func (e JobEngine) FlushEvents() { s := e.job; s.flushEvents() }
