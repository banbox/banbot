package runtime

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// With ai_advice.review.apply the reviewer is also the engine.ReviewPort of the run: it keeps the answers that ask for
// a change until the job of their order takes them at its next bar, and records what became of each. It cannot change
// an order itself; the engine does, under its own checks.

const (
	// applyWaiting bounds the answers that wait for a bar of their job; more are recorded as not taken.
	applyWaiting  = 512
	applyWrites   = 1024
	applyFull     = "expired_queue_full"
	applyNoBar    = "expired_no_bar" // its job had no bar while it was usable
	applyRunEnded = "expired_run_ended"
)

// Keys of AdviceReviewStatus.Applied.
const (
	appliedVeto   = "veto"   // an entry cancelled before it filled
	appliedClose  = "close"  // an order or position closed
	appliedShrink = "shrink" // an entry made smaller
	appliedReduce = "reduce" // a part of a position closed
	appliedStop   = "stop"   // a stop moved closer
	appliedHeld   = "held"   // a looser stop of the strategy held back
)

type applyKey struct{ policy, instrument, timeframe string }

// applyAnswer is one answer waiting for a bar.
type applyAnswer struct {
	call  engine.ReviewCall
	side  string
	barMS int64 // the question's bar: it is taken at a later one
	key   applyKey
	order advice.OrderRef
}

var _ engine.ReviewPort = (*adviceReviewer)(nil)

// startApply sets the mode of applying and starts the goroutine that records it.
func (r *adviceReviewer) startApply(mode string) {
	r.apply = mode
	r.waiting, r.taken = map[applyKey][]applyAnswer{}, map[string]applyAnswer{}
	r.applied, r.dropped = map[string]int64{}, map[string]int64{}
	r.writes = make(chan applyWrite, applyWrites)
	r.s.spawn("runtime.advice review apply records", r.recordApplied)
}

// offer keeps an answer that asks for a change until its job's next bar.
func (r *adviceReviewer) offer(item reviewItem, rec advice.Record, v advice.Verdict, b advice.Bounds) {
	if r.apply == "" {
		return
	}
	call, asks := engine.NewReviewCall(rec.ID, rec.Kind, v, b, rec.VisibleAtMS)
	if !asks {
		return
	}
	a := applyAnswer{call: call, side: rec.Side, barMS: rec.BarEndMS, key: applyKey{rec.Policy, rec.Instrument, rec.TimeFrame}, order: item.order}
	if item.trigger == reviewTriggerEntry {
		a.call.OrderID, _ = strconv.ParseInt(item.order.ID, 10, 64)
	} else {
		a.call.OrderID = item.position.OrderID
		a.order = advice.OrderRef{ID: strconv.FormatInt(item.position.OrderID, 10), HistoryKey: item.position.HistoryKey}
	}
	if a.call.OrderID == 0 {
		return
	}
	r.expire(func(w applyAnswer) bool {
		return w.barMS+engine.ReviewMaxBars*reviewTFMS(w.key.timeframe) < rec.VisibleAtMS
	}, applyNoBar)
	r.mu.Lock()
	n := len(r.taken)
	for _, list := range r.waiting {
		n += len(list)
	}
	if n < applyWaiting {
		r.waiting[a.key] = append(r.waiting[a.key], a)
		r.mu.Unlock()
		return
	}
	r.taken[rec.ID] = a
	r.mu.Unlock()
	r.notTaken(a, applyFull)
}

// expire records the waiting answers that match as not taken, for the given reason.
func (r *adviceReviewer) expire(match func(applyAnswer) bool, reason string) {
	var gone []applyAnswer
	r.mu.Lock()
	for key, list := range r.waiting {
		list = slices.DeleteFunc(list, func(a applyAnswer) bool {
			if !match(a) {
				return false
			}
			gone = append(gone, a)
			r.taken[a.call.RecordID] = a
			return true
		})
		if r.waiting[key] = list; len(list) == 0 {
			delete(r.waiting, key)
		}
	}
	r.mu.Unlock()
	for _, a := range gone {
		r.notTaken(a, reason)
	}
}

func (r *adviceReviewer) notTaken(a applyAnswer, reason string) {
	r.ReviewDone(a.call, engine.ReviewResult{OrderID: a.call.OrderID, Effect: advice.EffectDropped, Reason: reason, Keep: 1,
		AtMS: a.call.VisibleMS, Hypothetical: r.apply == config.AdviceShadow})
}

// TakeReviews implements engine.ReviewPort. An answer that is too old by now is recorded as expired instead.
func (r *adviceReviewer) TakeReviews(sub engine.AdviceSubject, _ []engine.ReviewOrder) []engine.ReviewCall {
	key := applyKey{sub.Policy, sub.Instrument, sub.TimeFrame}
	tfMS := reviewTFMS(sub.TimeFrame)
	var due, stale []applyAnswer
	r.mu.Lock()
	list := r.waiting[key]
	if len(list) == 0 {
		r.mu.Unlock()
		return nil
	}
	list = slices.DeleteFunc(list, func(a applyAnswer) bool {
		if !a.call.Due(sub, a.barMS) {
			return false
		}
		r.taken[a.call.RecordID] = a
		if a.call.Stale(sub, a.barMS, tfMS) {
			stale = append(stale, a)
		} else {
			due = append(due, a)
		}
		return true
	})
	if r.waiting[key] = list; len(list) == 0 {
		delete(r.waiting, key)
	}
	r.mu.Unlock()
	for _, a := range stale {
		r.notTaken(a, engine.ReviewStale)
	}
	slices.SortFunc(due, func(a, b applyAnswer) int { return engine.CompareReviewCalls(a.call, b.call) })
	calls := make([]engine.ReviewCall, len(due))
	for i, a := range due {
		calls[i] = a.call
	}
	return calls
}

// StopHeld implements engine.ReviewPort: memory only.
func (r *adviceReviewer) StopHeld(sub engine.AdviceSubject, orderID int64, recordID string, wanted, kept, price float64) {
	r.mu.Lock()
	r.applied[appliedHeld]++
	r.mu.Unlock()
	order := advice.OrderRef{ID: strconv.FormatInt(orderID, 10)}
	r.write(applyWrite{record: recordID, row: advice.Outcome{ID: recordID + "/h/" + order.ID, RecordID: recordID, AtMS: sub.NowMS,
		Instrument: sub.Instrument, Act: advice.EffectStopHeld, Ratio: 1, Reason: fmt.Sprintf("kept %v, strategy asked %v", kept, wanted),
		Trigger: advice.TriggerApply, OrderRef: order, Quote: price}, held: true})
}

func (r *adviceReviewer) write(w applyWrite) {
	select {
	case r.writes <- w:
	default:
		log.Warn("ai_advice.review: the records fall behind, one is lost")
	}
}

type applyWrite struct {
	row    advice.Outcome
	record string
	order  string
	held   bool          // a row only: the record keeps the effect of what was done
	skip   *advice.Point // an entry that was not asked about, for the replay of the run
	why    string
}

// ReviewDone implements engine.ReviewPort: memory only.
func (r *adviceReviewer) ReviewDone(call engine.ReviewCall, res engine.ReviewResult) {
	r.mu.Lock()
	a, known := r.taken[call.RecordID]
	if !known {
		r.mu.Unlock()
		return
	}
	delete(r.taken, call.RecordID)
	if res.Effect == advice.EffectDropped {
		r.dropped[res.Reason]++
	} else {
		for _, what := range appliedActions(call.Kind, res) {
			r.applied[what]++
		}
	}
	r.mu.Unlock()
	w := applyWrite{record: call.RecordID, order: a.order.ID, row: advice.Outcome{ID: call.RecordID + "/a", RecordID: call.RecordID,
		AtMS: res.AtMS, Instrument: a.key.instrument, Side: a.side, Act: res.Effect, Ratio: res.Keep, Reason: res.Reason,
		Hypothetical: res.Hypothetical, Trigger: advice.TriggerApply, OrderRef: a.order, Quote: res.Price, Held: res.Held}}
	r.write(w)
}

// appliedActions are the keys of Applied an action counts under.
func appliedActions(kind advice.Kind, res engine.ReviewResult) []string {
	var out []string
	switch res.Effect {
	case advice.EffectBlocked:
		out = append(out, appliedVeto)
	case advice.EffectExited:
		out = append(out, appliedClose)
	case advice.EffectReduced:
		if kind == advice.KindEntry {
			out = append(out, appliedShrink)
		} else {
			out = append(out, appliedReduce)
		}
	}
	if res.Stop > 0 {
		out = append(out, appliedStop)
	}
	return out
}

// recordApplied writes what became of answers until the run ends, then what is left.
func (r *adviceReviewer) recordApplied() {
	for {
		select {
		case w := <-r.writes:
			r.writeApplied(w)
		case <-r.s.ctx.Done():
			r.expire(func(applyAnswer) bool { return true }, applyRunEnded)
			for len(r.writes) > 0 {
				r.writeApplied(<-r.writes)
			}
			return
		}
	}
}

func (r *adviceReviewer) writeApplied(w applyWrite) {
	defer r.recovered("record what a review did")
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.s.ctx), adviceStoreWait)
	defer cancel()
	if w.skip != nil {
		r.engine.NotAsked(ctx, *w.skip, w.why)
		return
	}
	err := r.s.store.AddOutcomes(ctx, []advice.Outcome{w.row}, nil)
	if err == nil && !w.row.Hypothetical && !w.held {
		order := w.order
		switch w.row.Act {
		case advice.EffectBlocked, advice.EffectDropped:
			order = ""
		}
		err = r.s.store.Mark(ctx, w.record, w.row.Act, order)
	}
	if err != nil {
		r.skip(advice.KindEntry, reviewSkipStore)
		log.Warn("ai_advice.review: cannot record what a review did", zap.String("id", w.record), zap.Error(err))
	}
}

// appliedCounts copies the counts of what was applied; r.mu is held.
func (r *adviceReviewer) appliedCounts(out *AdviceReviewStatus) {
	if r.apply == "" {
		return
	}
	out.Apply, out.Applied, out.Dropped = r.apply, maps.Clone(r.applied), maps.Clone(r.dropped)
}
