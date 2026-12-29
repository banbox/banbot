package runtime

import (
	"cmp"
	"context"
	"crypto/rand"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/biz/aientry"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// adviceNotes is how many notes may wait for the worker before more are dropped.
const adviceNotes = 1024

// adviceNote is work the gate or the supervisor hands to the worker of the gate.
type adviceNote struct {
	shadow  *advice.Record  // a posture for the shadow timeline
	outcome *advice.Outcome // or: what a posture did to an entry
	entryID string          // or: the order an entry became
	order   advice.OrderRef
}

// postureTimeline is what advice.Timeline and advice.ShadowTimeline have in common.
type postureTimeline interface {
	Put(advice.Record)
	Forget(untilMS int64)
	AtSide(policy, instrument, side string, nowMS int64) (advice.Record, advice.PostureState)
	Replaced(rec advice.Record) (advice.Record, bool)
}

type postureSubject struct{ policy, instrument string }

// adviceGate is the engine.AdvicePort of a dry_run. It answers from the postures in memory. In mode shadow it holds a
// ShadowTimeline, works out what it would have said, counts that and lets every entry pass.
type adviceGate struct {
	cfg    *config.AIAdviceConfig
	shadow bool
	line   postureTimeline
	notes  chan adviceNote
	review *adviceReviewer // of single orders, nil when off; set before the gate is bound
	// set before the gate is bound: the proposer, nil when off, and a gate without postures (posture.source off)
	proposer  *aientry.Proposer
	noPosture bool

	dropped atomic.Int64
	run     string // start of the entry IDs of this run
	entries atomic.Uint64

	mu         sync.Mutex // held for map access only
	confidence map[string]postureConfidence
	subjects   map[postureSubject]bool // with a posture published in this run
	count      AdviceEntryCounts
}

type postureConfidence struct {
	value   float64
	expires int64
}

var (
	_ engine.AdvicePort          = (*adviceGate)(nil)
	_ engine.AdviceOrderObserver = (*adviceGate)(nil)
)

func newAdviceGate(cfg *config.AIAdviceConfig, shadow bool) *adviceGate {
	g := &adviceGate{cfg: cfg, shadow: shadow, line: &advice.Timeline{}, notes: make(chan adviceNote, adviceNotes), run: rand.Text()[:10],
		confidence: map[string]postureConfidence{}, subjects: map[postureSubject]bool{}, count: AdviceEntryCounts{ByReason: map[string]int64{}}}
	if shadow {
		g.line = &advice.ShadowTimeline{}
	}
	return g
}

// publish makes an ok posture visible. The timelines refuse a record of the other mode.
func (g *adviceGate) publish(rec advice.Record) {
	if g.shadow {
		g.note(adviceNote{shadow: &rec})
		return
	}
	g.renew(rec)
}

// renew puts a posture that has just become visible. What is dated further ahead than that was made under a wrong clock.
func (g *adviceGate) renew(rec advice.Record) {
	g.forgetFuture(rec.VisibleAtMS)
	g.put(rec)
}

func (g *adviceGate) forgetFuture(nowMS int64) { g.line.Forget(nowMS + advice.MaxClockLeadMS) }

func (g *adviceGate) put(rec advice.Record) {
	answer, _, err := rec.Apply(advice.Bounds{})
	if err != nil {
		return
	}
	g.mu.Lock()
	maps.DeleteFunc(g.confidence, func(_ string, c postureConfidence) bool { return c.expires <= rec.VisibleAtMS })
	g.confidence[rec.ID] = postureConfidence{answer.Confidence, rec.ExpiresAtMS}
	g.subjects[postureSubject{rec.Policy, rec.Instrument}] = true
	g.mu.Unlock()
	g.line.Put(rec)
}

// note queues work without waiting.
func (g *adviceGate) note(n adviceNote) {
	select {
	case g.notes <- n:
	default:
		g.dropped.Add(1)
	}
}

// posture is the view of a policy and instrument at nowMS, the same as a replay of the recording has.
// The record is the one that limits the side the most, or with side "" both sides.
func (g *adviceGate) posture(policy, instrument, side string, nowMS int64) (strat.AdviceView, advice.Record, advice.PostureState) {
	rec, state := g.line.AtSide(policy, instrument, side, nowMS)
	if state != advice.PostureActive {
		return strat.AdviceView{}, advice.Record{}, state
	}
	g.mu.Lock()
	confidence := g.confidence[rec.ID].value
	g.mu.Unlock()
	v := strat.AdviceView{Active: true, AllowLong: rec.Verdict.AllowLong, AllowShort: rec.Verdict.AllowShort,
		Confidence: confidence, VisibleMS: rec.VisibleAtMS, ExpiresMS: rec.ExpiresAtMS}
	for _, side := range []string{advice.SideLong, advice.SideShort} {
		if scale, usable := rec.Verdict.Scale(side); usable {
			v.Scale = scale
		}
	}
	return v, rec, state
}

// GateEntry implements engine.AdvicePort.
func (g *adviceGate) GateEntry(ask engine.AdviceAsk, req *strat.EnterReq) strat.AdviceGate {
	pass := strat.AdviceGate{Act: strat.AdvicePass, Ratio: 1}
	if !g.cfg.AppliesTo(ask.Policy) {
		return pass
	}
	var rec advice.Record
	gate := pass
	if !g.noPosture {
		var view strat.AdviceView
		view, rec, _ = g.posture(ask.Policy, ask.Instrument, advice.SideOf(ask.Short), ask.NowMS)
		gate = view.Gate(ask.Short)
		act := g.countEntry(gate)
		if rec.ID != "" {
			gate.RecordID = rec.ID
			gate.EntryID = g.noteEntry(ask, rec, gate, act)
			pass.EntryID = gate.EntryID
		}
	}
	if ask.Proposal != "" { // the proposer records its entries, and they are not reviewed
		if g.shadow {
			return pass
		}
		return g.proposed(ask, gate)
	}
	if g.review != nil && g.review.cfg.Entries {
		// an entry that goes on without a posture is reviewed all the same
		if gate.EntryID == "" && (g.shadow || gate.Act != strat.AdviceBlock) {
			gate.EntryID = g.entryID()
			pass.EntryID = gate.EntryID
		}
		g.review.name(gate.EntryID, ask, req, gate, rec.ID != "")
	}
	if g.shadow {
		return pass
	}
	return gate
}

// proposed records what the gate answered to the entry of a proposal, and gives it an ID to link its order by.
func (g *adviceGate) proposed(ask engine.AdviceAsk, gate strat.AdviceGate) strat.AdviceGate {
	if ask.Proposal == "" || g.proposer == nil {
		return gate
	}
	if gate.EntryID == "" {
		gate.EntryID = g.entryID()
	}
	g.proposer.EntryGated(ask.Proposal, gate.EntryID, gate)
	return gate
}

// noteEntry queues the outcome of an entry a posture decided and returns the ID it is stored under.
func (g *adviceGate) noteEntry(ask engine.AdviceAsk, rec advice.Record, gate strat.AdviceGate, act advice.Effect) string {
	id := g.entryID()
	g.note(adviceNote{outcome: &advice.Outcome{ID: id, RecordID: rec.ID, AtMS: ask.NowMS, Instrument: ask.Instrument, Side: advice.SideOf(ask.Short),
		Act: act, Ratio: gate.Ratio, Reason: gate.Reason, Hypothetical: g.shadow}})
	return id
}

func (g *adviceGate) entryID() string { return g.run + "-" + strconv.FormatUint(g.entries.Add(1), 36) }

// EntryOrdered notes the order an entry became. A lost note leaves the outcome without an order and nothing else.
func (g *adviceGate) EntryOrdered(entryID string, orderID int64, historyKey string) {
	order := advice.OrderRef{ID: strconv.FormatInt(orderID, 10), HistoryKey: historyKey}
	g.note(adviceNote{entryID: entryID, order: order})
	if g.review != nil {
		g.review.ordered(entryID, order)
	}
	if g.proposer != nil {
		g.proposer.Ordered(entryID, order)
	}
}

func (g *adviceGate) countEntry(gate strat.AdviceGate) advice.Effect {
	g.mu.Lock()
	defer g.mu.Unlock()
	switch gate.Act {
	case strat.AdvicePass:
		g.count.Passed++
		return advice.EffectPassed
	case strat.AdviceScale:
		g.count.Scaled++
		return advice.EffectReduced
	}
	g.count.Blocked++
	g.count.ByReason[gate.Reason]++
	return advice.EffectBlocked
}

// View implements engine.AdvicePort.
func (g *adviceGate) View(sub engine.AdviceSubject) (strat.AdviceView, bool) {
	if g.shadow || g.noPosture || !g.cfg.AppliesTo(sub.Policy) {
		return strat.AdviceView{}, false
	}
	view, _, _ := g.posture(sub.Policy, sub.Instrument, "", sub.NowMS)
	return view, true
}

func (g *adviceGate) counts() AdviceEntryCounts {
	g.mu.Lock()
	defer g.mu.Unlock()
	c := g.count
	c.ByReason = maps.Clone(c.ByReason)
	return c
}

// subjectsWith returns the policies as a whole and every instrument that has had a posture of its own, sorted.
func (g *adviceGate) subjectsWith(policies []string) []postureSubject {
	g.mu.Lock()
	all := maps.Clone(g.subjects)
	g.mu.Unlock()
	if g.noPosture {
		return nil
	}
	for _, p := range policies {
		all[postureSubject{p, advice.AllInstruments}] = true
	}
	return slices.SortedFunc(maps.Keys(all), func(a, b postureSubject) int {
		return cmp.Or(cmp.Compare(a.policy, b.policy), cmp.Compare(a.instrument, b.instrument))
	})
}

var postureStates = [...]string{advice.PostureNone: "none", advice.PostureActive: "active", advice.PostureExpired: "expired",
	advice.PostureNotYetVisible: "not_yet_visible"}

// postures lists the current postures for a status.
func (g *adviceGate) postures(policies []string, nowMS int64) []AdvicePosture {
	out := []AdvicePosture{}
	for _, sub := range g.subjectsWith(policies) {
		view, rec, state := g.posture(sub.policy, sub.instrument, "", nowMS)
		out = append(out, AdvicePosture{Policy: sub.policy, Instrument: sub.instrument, State: postureStates[state],
			Applied: view.Active && !g.shadow, RecordID: rec.ID, AllowLong: view.AllowLong, AllowShort: view.AllowShort,
			Ratio: view.Scale, Confidence: view.Confidence, Reason: rec.Reason, Model: rec.Model,
			VisibleMS: view.VisibleMS, ExpiresMS: view.ExpiresMS})
	}
	return out
}

// effectRank orders what a posture did to the entries it decided. The store keeps the strongest; knowing it here saves
// most of the writes.
var effectRank = map[advice.Effect]int{advice.EffectPassed: 1, advice.EffectReduced: 2, advice.EffectBlocked: 3}

// work handles the notes until ctx ends, then stores what is still queued. Trading never waits for it.
func (g *adviceGate) work(ctx context.Context, store advice.Store) {
	marked := map[string]advice.Effect{}
	for {
		select {
		case <-ctx.Done():
			g.handle(ctx, store, nil, marked)
			return
		case n := <-g.notes:
			g.handle(ctx, store, []adviceNote{n}, marked)
		}
	}
}

// handle takes what else is queued and stores it all at once. The end of the run does not cut the write short.
func (g *adviceGate) handle(ctx context.Context, store advice.Store, batch []adviceNote, marked map[string]advice.Effect) {
	for len(batch) < adviceNotes {
		select {
		case n := <-g.notes:
			batch = append(batch, n)
			continue
		default:
		}
		break
	}
	var rows []advice.Outcome
	orders := map[string]advice.OrderRef{}
	for _, n := range batch {
		switch {
		case n.shadow != nil:
			g.renew(*n.shadow)
		case n.outcome != nil:
			rows = append(rows, *n.outcome)
		default:
			orders[n.entryID] = n.order
		}
	}
	if len(rows)+len(orders) == 0 {
		return
	}
	wait, cancel := context.WithTimeout(context.WithoutCancel(ctx), adviceStoreWait)
	defer cancel()
	if err := store.AddOutcomes(wait, rows, orders); err != nil {
		g.dropped.Add(int64(len(rows) + len(orders)))
		log.Warn("ai_advice: cannot record what the postures did", zap.Int("notes", len(rows)+len(orders)), zap.Error(err))
	}
	g.mark(wait, store, rows, marked)
}

// mark writes the strongest effect of the applied postures to their records.
func (g *adviceGate) mark(ctx context.Context, store advice.Store, rows []advice.Outcome, marked map[string]advice.Effect) {
	for _, o := range rows {
		if o.Hypothetical || effectRank[o.Act] <= effectRank[marked[o.RecordID]] {
			continue
		}
		if err := store.Mark(ctx, o.RecordID, o.Act, ""); err != nil {
			g.dropped.Add(1)
			log.Warn("ai_advice: cannot record what a posture did", zap.String("id", o.RecordID), zap.Error(err))
			continue
		}
		if len(marked) >= adviceNotes {
			clear(marked)
		}
		marked[o.RecordID] = o.Act
	}
}
