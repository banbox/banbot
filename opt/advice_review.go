package opt

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	utils2 "github.com/banbox/banexg/utils"
)

// A replay with ai_advice.review.apply hands the recorded answers to the engine at the bars a paper run takes them:
// those about entries are found by the decision point of the entry, those about positions by the policy, instrument,
// side, enter tag and entry bar of an open order. Nothing is asked.

var _ engine.ReviewPort = (*adviceReplay)(nil)

// AdviceReviews counts what the recorded reviews did in a replay.
type AdviceReviews struct {
	Hit     int `json:"hit"`     // recorded reviews used as recorded
	Drifted int `json:"drifted"` // used at another entry price, or with another effect than the paper run recorded
	Miss    int `json:"miss"`    // entries of the run that were reviewed under no record; they are left as they are
	Applied int `json:"applied"` // answers that changed an order
	Unused  int `json:"unused"`  // recorded within the replayed time and never used
	// NotAsked are entries the paper run passed over for its rate or budget limit: left as they are, and no miss.
	NotAsked int `json:"not_asked"`
	// Held counts orders whose strategy asked for a looser stop than a review had set.
	Held int `json:"held"`
}

type reviewSubject struct{ policy, instrument, timeframe string }

type reviewEntryPoint struct {
	reviewSubject
	barMS     int64
	tag, side string
	seq       int
}

type reviewRecorded struct {
	record  advice.Record
	bounds  advice.Bounds
	entryMS int64 // bar in which a reviewed position was entered, 0 when the recording does not say
	seq     int   // ordinal among the positions of that bar, side and tag
	used    bool
	drifted bool
	skipped bool // the paper run did not ask
}

type reviewWaiting struct {
	rec  *reviewRecorded
	call engine.ReviewCall
}

type reviewReplay struct {
	entries   map[reviewEntryPoint]*reviewRecorded
	positions map[reviewSubject][]*reviewRecorded // by question bar
	all       []*reviewRecorded
	seqs      map[reviewEntryPoint]int
	named     map[string]*reviewRecorded // entry ID -> review, until the entry has its order
	waiting   map[reviewSubject][]reviewWaiting
	taken     map[string]*reviewRecorded // by record ID
	claims    map[string]int64           // order of the recording -> order of this run
	entryIDs  int
	counts    AdviceReviews
	// entryAsked and positionsDue run before a lookup; a test records the answers there, as a paper run would
	entryAsked   func(reviewEntryPoint, engine.AdviceAsk, *strat.EnterReq)
	positionsDue func(engine.AdviceSubject, []engine.ReviewOrder)
}

func (a *adviceReplay) loadReviews() error {
	r := &reviewReplay{entries: map[reviewEntryPoint]*reviewRecorded{}, positions: map[reviewSubject][]*reviewRecorded{},
		seqs: map[reviewEntryPoint]int{}, named: map[string]*reviewRecorded{}, waiting: map[reviewSubject][]reviewWaiting{},
		taken: map[string]*reviewRecorded{}, claims: map[string]int64{}}
	for _, rec := range a.records {
		if rec.Kind != advice.KindEntry && rec.Kind != advice.KindExit {
			continue
		}
		if err := r.add(rec); err != nil {
			return err
		}
	}
	for _, list := range r.positions {
		slices.SortStableFunc(list, func(x, y *reviewRecorded) int { return cmp.Compare(x.record.BarEndMS, y.record.BarEndMS) })
	}
	a.reviews = r
	return nil
}

// add files a recorded review by what it is about.
func (r *reviewReplay) add(rec advice.Record) error {
	var input struct {
		Bounds advice.Bounds `json:"bounds"`
		Data   struct {
			Account struct {
				Position struct {
					EntryBarMS int64 `json:"entry_bar_ms"`
					EntrySeq   int   `json:"entry_seq"`
				} `json:"position"`
			} `json:"account"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(rec.InputJSON), &input); err != nil {
		return fmt.Errorf("record %s: %w", rec.ID, err)
	}
	got := &reviewRecorded{record: rec, bounds: input.Bounds, entryMS: input.Data.Account.Position.EntryBarMS,
		seq: input.Data.Account.Position.EntrySeq, skipped: rec.Status == advice.StatusOverBudget && strings.HasPrefix(rec.Error, advice.NotAskedPrefix)}
	subject := reviewSubject{rec.Policy, rec.Instrument, rec.TimeFrame}
	r.all = append(r.all, got)
	if rec.Kind == advice.KindEntry {
		r.entries[reviewEntryPoint{subject, rec.BarEndMS, rec.Tag, rec.Side, rec.Seq}] = got
	} else {
		r.positions[subject] = append(r.positions[subject], got)
	}
	return nil
}

// nameReview finds the recorded review of a new entry, for the entries a paper run would ask about.
func (a *adviceReplay) nameReview(ask engine.AdviceAsk, req *strat.EnterReq, gate *strat.AdviceGate) {
	if !a.cfg.Review.Entries || req == nil || !a.cfg.AppliesTo(ask.Policy) || gate.Act == strat.AdviceBlock || ask.DecisionTF != "" ||
		time.Duration(utils2.TFToSecs(ask.TimeFrame))*time.Second < engine.ReviewMinTF {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	r := a.reviews
	point := reviewEntryPoint{reviewSubject: reviewSubject{ask.Policy, ask.Instrument, ask.TimeFrame}, barMS: ask.BarMS, tag: req.Tag,
		side: advice.SideOf(ask.Short)}
	seq := r.seqs[point]
	r.seqs[point] = seq + 1
	point.seq = seq
	if r.entryAsked != nil {
		r.entryAsked(point, ask, req)
	}
	got := r.entries[point]
	if got == nil {
		r.counts.Miss++
		return
	}
	got.used = true
	if got.skipped {
		r.counts.NotAsked++
		return
	}
	got.drifted = math.Abs(got.bounds.RefPrice-ask.Price) > 1e-6*math.Abs(ask.Price)
	if gate.EntryID == "" {
		r.entryIDs++
		gate.EntryID = "review:" + strconv.Itoa(r.entryIDs)
	}
	r.named[gate.EntryID] = got
}

func (a *adviceReplay) reviewOrdered(entryID string, orderID int64) {
	if a.reviews == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	r := a.reviews
	got := r.named[entryID]
	if got == nil {
		return
	}
	delete(r.named, entryID)
	if call, asks := got.call(); asks {
		call.OrderID = orderID
		key := reviewSubject{got.record.Policy, got.record.Instrument, got.record.TimeFrame}
		r.waiting[key] = append(r.waiting[key], reviewWaiting{got, call})
	}
}

// call is the call a recorded answer makes; a question that failed makes none.
func (got *reviewRecorded) call() (engine.ReviewCall, bool) {
	rec := got.record
	if rec.Status != advice.StatusOK {
		return engine.ReviewCall{}, false
	}
	return engine.NewReviewCall(rec.ID, rec.Kind, rec.Verdict, got.bounds, rec.VisibleAtMS)
}

// TakeReviews implements engine.ReviewPort.
func (a *adviceReplay) TakeReviews(sub engine.AdviceSubject, orders []engine.ReviewOrder) []engine.ReviewCall {
	if !a.cfg.AppliesTo(sub.Policy) {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	r := a.reviews
	key := reviewSubject{sub.Policy, sub.Instrument, sub.TimeFrame}
	var calls []engine.ReviewCall
	r.waiting[key] = slices.DeleteFunc(r.waiting[key], func(w reviewWaiting) bool {
		if !w.call.Due(sub, w.rec.record.BarEndMS) {
			return false
		}
		r.taken[w.call.RecordID] = w.rec
		calls = append(calls, w.call)
		return true
	})
	tfMS := int64(utils2.TFToSecs(sub.TimeFrame)) * 1000
	// a paper run takes an answer only while it is fresh
	calls = slices.DeleteFunc(calls, func(c engine.ReviewCall) bool {
		if !c.Stale(sub, r.taken[c.RecordID].record.BarEndMS, tfMS) {
			return false
		}
		r.taken[c.RecordID].used = false
		delete(r.taken, c.RecordID)
		return true
	})
	claimed := map[int64]bool{} // one answer per order and bar, as far as positions go
	if r.positionsDue != nil {
		r.positionsDue(sub, orders)
	}
	for _, got := range r.positions[key] {
		rec := got.record
		if rec.BarEndMS >= sub.BarMS {
			break
		}
		if got.used || a.cfg.Review.ExitsEvery == "" || rec.VisibleAtMS > sub.BarMS ||
			(engine.ReviewCall{VisibleMS: rec.VisibleAtMS}).Stale(sub, rec.BarEndMS, tfMS) {
			continue
		}
		order, found := r.claims[rec.OrderID], false
		if order != 0 && !claimed[order] {
			found = slices.ContainsFunc(orders, func(od engine.ReviewOrder) bool { return od.ID == order })
		} else if order == 0 {
			order, found = reviewedPosition(orders, got, tfMS, claimed)
		}
		if !found {
			continue
		}
		got.used = true
		claimed[order] = true
		if rec.OrderID != "" {
			r.claims[rec.OrderID] = order
		}
		if call, asks := got.call(); asks {
			call.OrderID = order
			r.taken[call.RecordID] = got
			calls = append(calls, call)
		}
	}
	slices.SortFunc(calls, engine.CompareReviewCalls)
	return calls
}

// reviewedPosition is the open order a recorded position review is about: the filled one of its side and enter tag
// entered nearest its entry bar, at most one bar apart, not one another answer of this bar is about; of several of one
// bar, the one of the recorded ordinal. A recording that does not say the bar needs there to be one.
func reviewedPosition(orders []engine.ReviewOrder, got *reviewRecorded, tfMS int64, claimed map[int64]bool) (id int64, found bool) {
	best, n := int64(math.MaxInt64), 0
	var same []int64
	for _, od := range orders {
		if od.EnterMS == 0 || advice.SideOf(od.Short) != got.record.Side || od.EnterTag != got.record.Tag {
			continue
		}
		n++
		gap := int64(0)
		if got.entryMS > 0 && tfMS > 0 {
			gap = od.EnterMS - od.EnterMS%tfMS - got.entryMS
			gap = max(gap, -gap)
			if gap > tfMS {
				continue
			}
		}
		switch {
		case gap < best:
			best, same = gap, []int64{od.ID}
		case gap == best:
			same = append(same, od.ID)
		}
	}
	if len(same) == 0 || got.entryMS == 0 && n != 1 {
		return 0, false
	}
	slices.Sort(same)
	id = same[min(got.seq, len(same)-1)]
	return id, !claimed[id]
}

// ReviewDone implements engine.ReviewPort.
func (a *adviceReplay) ReviewDone(call engine.ReviewCall, res engine.ReviewResult) {
	a.mu.Lock()
	defer a.mu.Unlock()
	r := a.reviews
	got := r.taken[call.RecordID]
	if got == nil {
		return
	}
	delete(r.taken, call.RecordID)
	changed := res.Effect != advice.EffectDropped
	if changed {
		r.counts.Applied++
	}
	// only a paper run that applied recorded an effect of its own
	recorded := got.record.Effect
	if recorded == "" || recorded == advice.EffectNone {
		recorded = advice.EffectDropped
	}
	if got.record.Mode == advice.ModePaper && recorded != res.Effect {
		got.drifted = true
	}
}

// StopHeld implements engine.ReviewPort.
func (a *adviceReplay) StopHeld(engine.AdviceSubject, int64, string, float64, float64, float64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.reviews.counts.Held++
}

// reviewCounts completes the counts at the end of the run; a.mu is held. A record of a paper run that applied says
// what it did there, so a replay that ends otherwise has drifted.
func (a *adviceReplay) reviewCounts(fromMS, toMS int64) AdviceReviews {
	r := a.reviews
	out := r.counts
	for _, got := range r.all {
		rec := got.record
		switch {
		case got.skipped:
		case got.used && got.drifted:
			out.Drifted++
		case got.used:
			out.Hit++
		case rec.Status == advice.StatusOK && rec.BarEndMS > fromMS && rec.BarEndMS <= toMS &&
			(rec.Kind == advice.KindEntry && a.cfg.Review.Entries || rec.Kind == advice.KindExit && a.cfg.Review.ExitsEvery != ""):
			out.Unused++
		}
	}
	return out
}
