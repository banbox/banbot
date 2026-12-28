package opt

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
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
	used    bool
	drifted bool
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
	entryIDs  int
	counts    AdviceReviews
	// entryAsked and positionsDue run before a lookup; a test records the answers there, as a paper run would
	entryAsked   func(reviewEntryPoint, engine.AdviceAsk, *strat.EnterReq)
	positionsDue func(engine.AdviceSubject, []engine.ReviewOrder)
}

func (a *adviceReplay) loadReviews() error {
	r := &reviewReplay{entries: map[reviewEntryPoint]*reviewRecorded{}, positions: map[reviewSubject][]*reviewRecorded{},
		seqs: map[reviewEntryPoint]int{}, named: map[string]*reviewRecorded{}, waiting: map[reviewSubject][]reviewWaiting{},
		taken: map[string]*reviewRecorded{}}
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
				} `json:"position"`
			} `json:"account"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(rec.InputJSON), &input); err != nil {
		return fmt.Errorf("record %s: %w", rec.ID, err)
	}
	got := &reviewRecorded{record: rec, bounds: input.Bounds, entryMS: input.Data.Account.Position.EntryBarMS}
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
	if r.positionsDue != nil {
		r.positionsDue(sub, orders)
	}
	for _, got := range r.positions[key] {
		rec := got.record
		if rec.BarEndMS >= sub.BarMS {
			break
		}
		if got.used || a.cfg.Review.ExitsEvery == "" || rec.VisibleAtMS > sub.BarMS || sub.BarMS-rec.BarEndMS > 10*tfMS {
			continue
		}
		order, found := reviewedPosition(orders, got, tfMS)
		if !found {
			continue
		}
		got.used = true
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
// entered nearest its entry bar, at most one bar apart; a recording that does not say the bar needs there to be one.
func reviewedPosition(orders []engine.ReviewOrder, got *reviewRecorded, tfMS int64) (id int64, found bool) {
	best, n := int64(math.MaxInt64), 0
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
		if gap < best {
			best, id, found = gap, od.ID, true
		}
	}
	return id, found && (got.entryMS > 0 || n == 1)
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

// reviewCounts completes the counts at the end of the run; a.mu is held. A record of a paper run that applied says
// what it did there, so a replay that ends otherwise has drifted.
func (a *adviceReplay) reviewCounts(fromMS, toMS int64) AdviceReviews {
	r := a.reviews
	out := r.counts
	for _, got := range r.all {
		rec := got.record
		switch {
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
