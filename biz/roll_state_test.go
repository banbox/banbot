package biz

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// Unit tests of the roll state machine (roll_state.go) with a scripted executor: how attempts are counted, what
// ends a leg, what the strategy hears, how partial fills are rolled and that a restart in any state repeats
// nothing.

type scriptExec struct {
	script     []rollTry
	n          int
	closeOnTry int // 1-based try that closes the old leg (0 = never)
	partialAt  int // 1-based try after which half of the leg was filled
	canOpenWhy string
	openedN    int
}

func (x *scriptExec) begin(*rollBook, *strat.StratJob, []*ormo.InOutOrder, *orm.AdjEvent) {}
func (x *scriptExec) working(*ormo.InOutOrder) bool                                       { return false }
func (x *scriptExec) canOpen(*rollBook, *rollLeg, *strat.StratJob, *orm.DataSeries) (bool, string) {
	return x.canOpenWhy == "", x.canOpenWhy
}
func (x *scriptExec) opened_(int)                                           {}
func (x *scriptExec) opened(*rollBook, []*ormo.InOutOrder, *orm.DataSeries) { x.openedN++ }
func (x *scriptExec) try(b *rollBook, leg *rollLeg, od *ormo.InOutOrder, _ *strat.StratJob, _ *orm.DataSeries) rollTry {
	x.n++
	if x.partialAt == x.n {
		od.Exit = &ormo.ExOrder{Filled: od.Enter.Filled / 2}
		od.Status = ormo.InOutStatusPartExit
	}
	if x.closeOnTry == x.n {
		od.Exit = &ormo.ExOrder{Filled: od.Enter.Filled}
		od.Status = ormo.InOutStatusFullExit
		return rollTry{Kind: tryClosed}
	}
	if x.n <= len(x.script) {
		return x.script[x.n-1]
	}
	return rollTry{Kind: tryDeferred, Reason: "limit_down"}
}

// forcingExec is scriptExec with the back-test's last-price fallback.
type forcingExec struct{ *scriptExec }

func (x forcingExec) forceClose(_ *rollBook, _ *rollLeg, od *ormo.InOutOrder, _ int64) bool {
	od.Exit = &ormo.ExOrder{Filled: od.Enter.Filled}
	od.Status = ormo.InOutStatusFullExit
	return true
}

// recMgr records the entries a release places.
type recMgr struct {
	fakeRollMgr
	job     *strat.StratJob
	entries []*strat.EnterReq
}

func (m *recMgr) ProcessOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	m.entries = append(m.entries, job.Entrys...)
	job.Entrys = nil
	return nil, nil, nil
}

type rollRig struct {
	env   *scnEnv
	inss  []*orm.Instrument
	od    *ormo.InOutOrder
	job   *strat.StratJob
	mgr   *recMgr
	store *memRollStore
	evt   *orm.AdjEvent
	t0    int64
}

func newRollRig(t *testing.T, retries int, onFail string) *rollRig {
	env, _, inss, od := rollSetup(t, "auto")
	env.deps.Strategies.ConfigView().Markets["sim"].Roll = &config.RollConfig{CloseRetryBars: retries, OnCloseFail: onFail}
	r := &rollRig{env: env, inss: inss, od: od, job: rollJob(env), mgr: &recMgr{}, store: &memRollStore{},
		t0: env.ms("2024-03-06 21:00")}
	r.evt = &orm.AdjEvent{Sid: inss[0].ID, Kind: orm.AdjEventRoll, PriceRatio: 1.02, PrevSubIns: inss[1], SubIns: inss[2], TimeMS: r.t0}
	env.deps.Strategies.NoteMapped(inss[0].ID, inss[2], r.t0)
	return r
}

func (r *rollRig) book(x rollExec) *rollBook {
	return newRollBook(rollEnv{deps: r.env.deps, account: r.env.mgr.Account, mgr: func() IOrderMgr { return r.mgr },
		owns: func(*strat.StratJob) bool { return true }, clock: func() int64 { return r.t0 }}, r.store, x)
}

func (r *rollRig) bar(i int) *orm.DataSeries {
	return &orm.DataSeries{Sid: r.inss[0].ID, TimeFrame: r.env.setup.TF, TimeMS: r.t0 + int64(i)*3600_000, EndMS: r.t0 + int64(i+1)*3600_000}
}

func (r *rollRig) seq() []string {
	r.job.Eng().FlushEvents()
	return rollSeq(r.env.events)
}

func (r *rollRig) leg() rollLeg { return r.book(&scriptExec{}).Legs()[0] }

// Every failed attempt is one retry of one bar: not the same bar twice, not a bar of another timeframe, not a
// closed-session deferral. The bound is 1 + close_retry_bars attempts; then a live roll holds the position:
// failed state, one EvtRollClose{failed}, one EvtOrderRejected{roll_close_failed}, no further attempt and no entry.
func TestRollBookCountsPerBarAndHoldsOnExhaustion(t *testing.T) {
	r := newRollRig(t, 2, "")
	x := &scriptExec{script: []rollTry{{Kind: tryDeferred, Reason: "out_of_session", NoCount: true}}}
	b := r.book(x)
	b.open(r.job, []*ormo.InOutOrder{r.od}, r.evt, false)
	b.step(r.bar(0))
	b.step(r.bar(0)) // the same bar again is not another attempt
	if x.n != 1 || r.leg().Tries != 0 {
		t.Fatalf("a closed-session deferral or a repeated bar counted: tries=%d attempts=%d", r.leg().Tries, x.n)
	}
	other := r.bar(1)
	other.TimeFrame = "5m"
	b.step(other)
	if x.n != 1 {
		t.Fatalf("a bar of another timeframe is an attempt")
	}
	for i := 1; i <= 3; i++ {
		b.step(r.bar(i))
	}
	l := r.leg()
	if l.state() != RollStateFailed || l.Tries != 3 || x.n != 4 {
		t.Fatalf("state=%s tries=%d attempts=%d", l.state(), l.Tries, x.n)
	}
	b.step(r.bar(4))
	if x.n != 4 {
		t.Fatalf("a failed leg was attempted again")
	}
	want := []string{"roll_close/deferred/out_of_session/0", "roll_close/deferred/limit_down/1", "roll_close/deferred/limit_down/2",
		"roll_close/deferred/limit_down/3", "roll_close/failed/limit_down/3", "rejected/roll_close_failed"}
	if got := r.seq(); len(got) != len(want) || got[0] != want[0] {
		t.Fatalf("events: %v", got)
	} else {
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("events: %v want %v", got, want)
			}
		}
	}
	if len(r.mgr.entries) != 0 || r.od.Status >= ormo.InOutStatusFullExit {
		t.Fatalf("the position must stay on the old contract with no entry on the new one: entries=%d", len(r.mgr.entries))
	}
}

// The back-test's terminal behaviour is the fallback at the last known price: the leg is closed, the entry follows.
func TestRollBookBacktestForcesAfterTheBound(t *testing.T) {
	r := newRollRig(t, 1, "")
	b := r.book(forcingExec{&scriptExec{}})
	b.open(r.job, []*ormo.InOutOrder{r.od}, r.evt, false)
	b.step(r.bar(0))
	b.step(r.bar(1))
	if l := r.leg(); l.state() != RollStateDone || l.ClosedQty != 2 {
		t.Fatalf("leg: %+v", l)
	}
	if len(r.mgr.entries) != 1 || r.mgr.entries[0].Amount != 2 {
		t.Fatalf("entries: %+v", r.mgr.entries)
	}
	got := r.seq()
	want := []string{"roll_close/deferred/limit_down/1", "roll_close/deferred/limit_down/2", "roll_close/forced/limit_down/2"}
	if len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("events: %v", got)
	}
}

// A refusal that never passes ends the roll at once, without using the retry budget.
func TestRollBookFailsFastOnANonRetryableRefusal(t *testing.T) {
	r := newRollRig(t, 5, "")
	x := &scriptExec{script: []rollTry{{Kind: tryFatal, Reason: "venue_reduce_only"}}}
	b := r.book(x)
	b.open(r.job, []*ormo.InOutOrder{r.od}, r.evt, false)
	b.step(r.bar(0))
	if l := r.leg(); l.state() != RollStateFailed || l.Tries != 0 || l.Reason != "venue_reduce_only" {
		t.Fatalf("leg: %+v", l)
	}
	b.step(r.bar(1))
	if x.n != 1 || len(r.mgr.entries) != 0 {
		t.Fatalf("attempts=%d entries=%d", x.n, len(r.mgr.entries))
	}
}

// retry_next_session: after the bound the lot waits out the trading day and gets a fresh bound the next day.
func TestRollBookRetriesNextSession(t *testing.T) {
	r := newRollRig(t, 1, config.OnCloseFailRetryNextSession)
	x := &scriptExec{closeOnTry: 4}
	b := r.book(x)
	b.open(r.job, []*ormo.InOutOrder{r.od}, r.evt, false)
	b.step(r.bar(0))
	b.step(r.bar(1)) // second failed attempt: the bound is used up for this day
	if l := r.leg(); l.state() != RollStatePendingClose || l.HoldDay == 0 || l.Tries != 0 || x.n != 2 {
		t.Fatalf("leg after the bound: %+v attempts=%d", l, x.n)
	}
	b.step(r.bar(2)) // same trading day (21:00 and 22:00 are trading day 03-07): waits
	if x.n != 2 {
		t.Fatalf("attempted again on the same trading day")
	}
	next := r.bar(0)
	next.TimeMS += 12 * 3600_000 // 2024-03-07 09:00: still trading day 03-07 (the night session belongs to it)
	b.step(next)
	if x.n != 2 {
		t.Fatalf("attempted again on the same trading day")
	}
	next.TimeMS += 24 * 3600_000 // 2024-03-08 09:00
	next.EndMS = next.TimeMS + 3600_000
	b.step(next)
	next.TimeMS += 4 * 3600_000 // 13:00
	b.step(next)
	if x.n != 4 || r.leg().state() != RollStateDone || len(r.mgr.entries) != 1 {
		t.Fatalf("attempts=%d leg=%+v entries=%d", x.n, r.leg(), len(r.mgr.entries))
	}
}

// Partial fills: while the close is worked at nothing is opened; a leg that ends with part of it closed gets an
// entry for the closed quantity (never more than was closed), carrying the identity of the old leg.
func TestRollBookRollsTheClosedQuantity(t *testing.T) {
	r := newRollRig(t, 5, "")
	x := &scriptExec{partialAt: 1, script: []rollTry{{Kind: tryDeferred, Reason: "unfilled"}, {Kind: tryFatal, Reason: "venue_reduce_only"}}}
	b := r.book(x)
	b.open(r.job, []*ormo.InOutOrder{r.od}, r.evt, false)
	b.step(r.bar(0))
	if len(r.mgr.entries) != 0 {
		t.Fatalf("an entry was placed while the old leg is still working")
	}
	b.step(r.bar(1))
	l := r.leg()
	if l.state() != RollStateFailed || l.ClosedQty != 1 || !l.Placed {
		t.Fatalf("leg: %+v", l)
	}
	if len(r.mgr.entries) != 1 || r.mgr.entries[0].Amount != 1 || r.mgr.entries[0].CommandID != strat.RollEntryCommandID(r.od.ID) {
		t.Fatalf("entries: %+v", r.mgr.entries)
	}
}

// A restart in every state repeats nothing: the records are the only memory, a new machine over the same store
// continues exactly where the old one stopped.
func TestRollBookRestartInEveryState(t *testing.T) {
	t.Run("pending_close", func(t *testing.T) {
		r := newRollRig(t, 5, "")
		b := r.book(&scriptExec{})
		b.open(r.job, []*ormo.InOutOrder{r.od}, r.evt, false)
		b.step(r.bar(0))
		x := &scriptExec{closeOnTry: 1}
		nb := r.book(x) // restart
		nb.open(r.job, []*ormo.InOutOrder{r.od}, r.evt, false)
		if len(nb.Legs()) != 1 || nb.Legs()[0].Tries != 1 {
			t.Fatalf("the roll replayed after the restart changed the record: %+v", nb.Legs())
		}
		nb.step(r.bar(1))
		r.book(&scriptExec{}).step(r.bar(2))
		if len(r.mgr.entries) != 1 || r.leg().state() != RollStateDone {
			t.Fatalf("entries=%d leg=%+v", len(r.mgr.entries), r.leg())
		}
	})
	t.Run("closed_pending_open", func(t *testing.T) {
		r := newRollRig(t, 5, "")
		b := r.book(&scriptExec{closeOnTry: 1, canOpenWhy: "out_of_session"})
		b.open(r.job, []*ormo.InOutOrder{r.od}, r.evt, false)
		b.step(r.bar(0))
		if l := r.leg(); l.state() != RollStateClosedPendingOpen || len(r.mgr.entries) != 0 {
			t.Fatalf("leg=%+v entries=%d", l, len(r.mgr.entries))
		}
		nb := r.book(&scriptExec{})
		nb.step(r.bar(1))
		nb.step(r.bar(2))
		r.book(&scriptExec{}).step(r.bar(3))
		if len(r.mgr.entries) != 1 || r.leg().state() != RollStateDone {
			t.Fatalf("entries=%d leg=%+v", len(r.mgr.entries), r.leg())
		}
	})
	t.Run("done and failed", func(t *testing.T) {
		r := newRollRig(t, 0, "")
		b := r.book(&scriptExec{closeOnTry: 1})
		b.open(r.job, []*ormo.InOutOrder{r.od}, r.evt, false)
		b.step(r.bar(0))
		for i := 1; i < 4; i++ {
			r.book(&scriptExec{}).step(r.bar(i))
		}
		r.book(&scriptExec{}).open(r.job, []*ormo.InOutOrder{r.od}, r.evt, false)
		if len(r.mgr.entries) != 1 {
			t.Fatalf("entries=%d", len(r.mgr.entries))
		}
	})
}

// close_only never opens the new leg.
func TestRollBookCloseOnlyOpensNothing(t *testing.T) {
	r := newRollRig(t, 5, "")
	b := r.book(&scriptExec{closeOnTry: 1})
	b.open(r.job, []*ormo.InOutOrder{r.od}, r.evt, true)
	b.step(r.bar(0))
	if len(r.mgr.entries) != 0 || r.leg().state() != RollStateDone {
		t.Fatalf("entries=%d leg=%+v", len(r.mgr.entries), r.leg())
	}
}

// scnLimitHook serves the price-limit snapshot of the scenario venue for TestRollQuoteUsesTheVenueSnapshot.
var scnLimitHook struct {
	calls int
	rec   *banexg.PriceLimit
}

func (e *scnExchange) FetchPriceLimits(symbol string, since int64, limit int, params map[string]interface{}) ([]*banexg.PriceLimit, *errs.Error) {
	scnLimitHook.calls++
	if scnLimitHook.rec == nil {
		return nil, nil
	}
	return []*banexg.PriceLimit{scnLimitHook.rec}, nil
}

// The pre-check takes the band from the last bar of the old contract when it is from the same trading day, from the
// venue's price-limit snapshot (once per symbol and trading day, also when it is empty) otherwise, and leaves it
// unknown (the close is sent) when neither knows.
func TestRollQuoteUsesTheVenueSnapshot(t *testing.T) {
	r := newRollRig(t, 5, "")
	b := r.book(&liveRoll{})
	old := r.inss[1]
	st := r.env.deps.Strategies
	atMS := r.t0 + 3600_000
	scnLimitHook.calls, scnLimitHook.rec = 0, nil
	defer func() { scnLimitHook.rec = nil }()

	if q := b.quoteOf(&liveRoll{}, old, atMS); q.LimitUp != 0 || q.LimitDown != 0 {
		t.Fatalf("unknown limits must stay unknown: %+v", q)
	}
	b.quoteOf(&liveRoll{}, old, atMS)
	if scnLimitHook.calls != 1 {
		t.Fatalf("an empty snapshot is cached per trading day: %d fetches", scnLimitHook.calls)
	}
	// the bar of the same trading day carries the band: no venue request at all
	row := r.env.rawRow(old, scnBar{At: "2024-03-06 21:00", C: 4800, Values: map[string]any{"limit_up": 5300.0, "limit_down": 4800.0}})
	row.IsWarmUp = false
	st.NoteContractBar(row)
	if q := b.quoteOf(&liveRoll{}, old, atMS); q.LimitDown != 4800 || q.LimitUp != 5300 || q.Last != 4800 {
		t.Fatalf("band from the bar: %+v", q)
	}
	// a bar of an earlier trading day says nothing about today's band: the snapshot of the new day answers
	next := atMS + 24*3600_000
	scnLimitHook.rec = &banexg.PriceLimit{Symbol: old.Symbol, Upper: 5200, Lower: 4700}
	q := b.quoteOf(&liveRoll{}, old, next)
	if q.LimitUp != 5200 || q.LimitDown != 4700 || q.Last != 4800 {
		t.Fatalf("band from the venue: %+v", q)
	}
	calls := scnLimitHook.calls
	b.quoteOf(&liveRoll{}, old, next)
	if scnLimitHook.calls != calls {
		t.Fatalf("the snapshot is fetched once per trading day")
	}
}
