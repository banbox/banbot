package advice

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func pushAs(t *testing.T, e *Engine, instrument, action string, long, short bool, ratio float64) Record {
	t.Helper()
	rec, _, err := e.Push(bg, PushedPosture{Policy: "p", Instrument: instrument, TTL: time.Hour, Answer: json.RawMessage(postureText(action, long, short, ratio))})
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

// Within a source the newest posture is the view of that source, also when it allows more than the one before.
func TestNewestPostureOfASourceCounts(t *testing.T) {
	c := newClock()
	e, _ := freshEngine(t, c, nil)
	var tl Timeline
	tight := pushAs(t, e, "a", "no_new", false, false, 0)
	if _, ok := tl.Replaced(tight); ok {
		t.Fatal("the first posture replaces something")
	}
	tl.Put(tight)
	c.Advance(time.Second)
	loose := pushAs(t, e, "a", "normal", true, true, 1)
	if was, ok := tl.Replaced(loose); !ok || was.ID != tight.ID || !loose.Verdict.Looser(was.Verdict) || was.Verdict.Looser(loose.Verdict) {
		t.Fatalf("replaced %+v %v", was, ok)
	}
	tl.Put(loose)
	if rec, state := tl.At("p", "a", loose.VisibleAtMS); state != PostureActive || rec.ID != loose.ID || !rec.Verdict.AllowLong || rec.Verdict.Ratio != 1 {
		t.Fatalf("%v %+v", state, rec.Verdict)
	}
	c.Advance(2 * time.Hour)
	late := pushAs(t, e, "a", "normal", true, true, 1)
	if _, ok := tl.Replaced(late); ok {
		t.Fatal("a posture that had run out is replaced")
	}
	if _, state := tl.At("p", "a", late.VisibleAtMS); state != PostureExpired {
		t.Fatal(state)
	}
}

func TestLooser(t *testing.T) {
	v := func(long, short bool, ratio float64) Verdict {
		return Verdict{Kind: KindPosture, Allow: (long || short) && ratio > 0, AllowLong: long, AllowShort: short, Ratio: ratio}
	}
	for _, tc := range []struct {
		now, old Verdict
		want     bool
	}{
		{v(true, true, 1), v(true, true, 1), false}, {v(true, true, 1), v(true, true, 0.5), true}, {v(true, true, 0.5), v(true, true, 1), false},
		{v(false, true, 0.1), v(true, false, 1), true}, {v(true, false, 0.4), v(true, true, 0.5), false}, {v(false, false, 0), v(true, true, 0), false},
	} {
		if got := tc.now.Looser(tc.old); got != tc.want {
			t.Errorf("%+v after %+v: %v", tc.now, tc.old, got)
		}
	}
}

// Whatever two sources say about an instrument and about all, the result is what every one of them allows, and never
// more than the strategy asked for.
func TestCombinedPosturesOnlyTighten(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	verdict := func() Verdict {
		long, short := r.Intn(2) == 0, r.Intn(2) == 0
		ratio := float64(r.Intn(5)) / 4
		return Verdict{Kind: KindPosture, Allow: (long || short) && ratio > 0, AllowLong: long, AllowShort: short, Ratio: ratio}
	}
	for range 500 {
		var tl Timeline
		var all []Record
		for i, at := range []struct {
			instrument, prompt string
			mode               Mode
		}{{"a", "posture", ModePaper}, {"*", "posture", ModePaper}, {"a", "", ModePush}, {"*", "", ModePush}} {
			if r.Intn(4) == 0 {
				continue
			}
			rec := Record{ID: string(rune('A' + i)), Point: Point{Kind: KindPosture, Policy: "p", Instrument: at.instrument}, Mode: at.mode, PromptID: at.prompt,
				Status: StatusOK, AskedMS: int64(1 + r.Intn(5)), VisibleAtMS: 10, ExpiresAtMS: 100, Verdict: verdict()}
			tl.Put(rec)
			all = append(all, rec)
		}
		for _, side := range []string{SideLong, SideShort} {
			rec, state := tl.AtSide("p", "a", side, 50)
			if (state == PostureActive) != (len(all) > 0) {
				t.Fatal(state, len(all))
			}
			got, _ := rec.Verdict.Scale(side)
			least := 1.0
			for _, one := range all {
				scale, _ := one.Verdict.Scale(side)
				least = min(least, scale)
			}
			if len(all) > 0 && got > least || got > 1 {
				t.Fatalf("%s: %v of %+v", side, got, all)
			}
			for _, one := range all { // the record named is one that limits the side as much as any
				if scale, _ := one.Verdict.Scale(side); one.ID == rec.ID && scale != least {
					t.Fatalf("%s: record %s leaves %v, the least is %v", side, one.ID, scale, least)
				}
			}
		}
	}
}

// A refusal belongs to the posture that refuses, not to a newer one that has nothing against the entry.
func TestCombinedPostureNamesTheLimit(t *testing.T) {
	c := newClock()
	e, _ := freshEngine(t, c, nil)
	var tl Timeline
	refusing := pushAs(t, e, "*", "no_new", false, false, 0)
	tl.Put(refusing)
	c.Advance(time.Second)
	tl.Put(pushAs(t, e, "a", "normal", true, true, 1))
	now := c.Now().UnixMilli()
	if rec, _ := tl.At("p", "a", now); rec.ID != refusing.ID || rec.Verdict.Allow || rec.VisibleAtMS != now {
		t.Fatalf("%+v", rec)
	}
	// each side has its own limit
	tl = Timeline{}
	half := pushAs(t, e, "*", "reduce", true, true, 0.5)
	long := pushAs(t, e, "a", "long_only", true, false, 1)
	tl.Put(half)
	tl.Put(long)
	for side, want := range map[string]string{SideLong: half.ID, SideShort: long.ID} {
		if rec, _ := tl.AtSide("p", "a", side, now); rec.ID != want || rec.Verdict.AllowShort || rec.Verdict.Ratio != 0.5 {
			t.Errorf("%s: %s %+v", side, rec.ID, rec.Verdict)
		}
	}
}

// The budget is one for the file, everything else is told apart by run.
func TestRunsShareTheBudgetOnly(t *testing.T) {
	s, c := openTestStore(t, ""), newClock()
	engine := func(identity string) *Engine {
		o := testOptions(s, c, replying(goodEntry))
		o.Identity, o.Budget.CallsPerDay = identity, 2
		o.NewID = nil
		return testEngine(t, o)
	}
	a, b := engine("a"), engine("b")
	first, _ := ask(a, c, entryPoint, time.Minute)
	second, _ := ask(a, c, entryPoint, time.Minute)
	third, _ := ask(b, c, entryPoint, time.Minute)
	if first.Status != StatusOK || first.Identity != "a" || second.Status != StatusOK || third.Status != StatusOverBudget || third.Identity != "b" {
		t.Fatal(first.Status, second.Status, third.Status)
	}
	if recs, err := s.List(bg, Query{Identity: "b"}); err != nil || len(recs) != 1 || recs[0].ID != third.ID {
		t.Fatalf("%+v %v", recs, err)
	}
	day := dayStartMS(c.Now().UnixMilli())
	if u, err := s.RunUsage(bg, "b", day); err != nil || u.Calls != 0 {
		t.Fatal(u, err)
	}
	if u, err := s.Usage(bg, day); err != nil || u.Calls != 2 {
		t.Fatal(u, err)
	}
	if _, err := LoadReplay(strings.NewReader(export(t, s))); err == nil || !strings.Contains(err.Error(), "mixes bots") {
		t.Fatal(err)
	}
}

// Records from the future neither pin the clock of a run nor concern another run.
func TestClockLeadOfTheStore(t *testing.T) {
	s, c := openTestStore(t, ""), newClock()
	engine := func(identity string) *Engine {
		o := testOptions(s, c, replying(goodEntry))
		o.Identity, o.NewID = identity, nil
		return testEngine(t, o)
	}
	now := c.Now().UnixMilli()
	if rec, _ := ask(engine("a"), c, entryPoint, time.Minute); rec.Status != StatusOK {
		t.Fatal(rec.Status)
	}
	c.Advance(12 * time.Hour)
	ask(engine("a"), c, entryPoint, time.Minute)
	c.ms.Store(now - 30_000)
	a, b := engine("a"), engine("b")
	if a.ClockLeadMS() != 12*3600_000+30_000 || b.ClockLeadMS() != 0 {
		t.Fatal(a.ClockLeadMS(), b.ClockLeadMS())
	}
	if rec, _ := ask(a, c, entryPoint, 2*time.Minute); rec.Status != StatusOK || rec.AskedMS != now { // goes on from the record in reach
		t.Fatalf("%s asked %d ms after", rec.Status, rec.AskedMS-now)
	}
	if rec, _ := ask(b, c, entryPoint, time.Minute); rec.Status != StatusOK || rec.AskedMS != now-30_000 {
		t.Fatalf("%s asked %d ms after", rec.Status, rec.AskedMS-now)
	}
}

func TestMarkKeepsTheStrongest(t *testing.T) {
	c := newClock()
	e, s := freshEngine(t, c, replying(goodEntry))
	rec, _ := ask(e, c, entryPoint, time.Minute)
	for _, step := range []struct{ mark, want Effect }{{EffectPassed, EffectPassed}, {EffectReduced, EffectReduced}, {EffectPassed, EffectReduced},
		{EffectBlocked, EffectBlocked}, {EffectReduced, EffectBlocked}, {EffectPassed, EffectBlocked}, {EffectExited, EffectExited}} {
		if err := s.Mark(bg, rec.ID, step.mark, ""); err != nil {
			t.Fatal(err)
		}
		if got := stored(t, s, rec.ID).Effect; got != step.want {
			t.Fatalf("%s: %s, want %s", step.mark, got, step.want)
		}
	}
}

func TestNamesArePlainText(t *testing.T) {
	c := newClock()
	e, _ := freshEngine(t, c, fakeBackend(func(ctx context.Context) (Reply, error) {
		r, _ := replying(goodEntry)(ctx)
		r.Model = "m\u202e-\u200b1\n"
		return r, nil
	}))
	if rec, _ := ask(e, c, entryPoint, time.Minute); rec.Model != "m-1" {
		t.Errorf("%q", rec.Model)
	}
	for _, bad := range []string{"a\u202eb", "a\u2028b", "a\u200bb", "a\nb", "\xff"} {
		for _, p := range []PushedPosture{{Model: bad}, {SourceRef: bad}} {
			p.Policy, p.Instrument, p.TTL, p.Answer = "p", "a", time.Hour, json.RawMessage(postureText("normal", true, true, 1))
			if _, _, err := e.Push(bg, p); err == nil {
				t.Errorf("%q accepted", bad)
			}
		}
	}
}

// A store of an earlier version is opened; its decisions belong to no run.
func TestIdentityUpgrade(t *testing.T) {
	path := filepath.Join(t.TempDir(), "advice.sqlite")
	s, c := openTestStore(t, path), newClock()
	rec, _ := ask(testEngine(t, testOptions(s, c, replying(goodEntry))), c, entryPoint, time.Minute)
	if _, err := s.(*sqliteStore).db.Exec("ALTER TABLE decisions DROP COLUMN identity"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTestStore(t, path)
	if got := stored(t, s, rec.ID); got.Identity != "" || got.Status != StatusOK {
		t.Fatalf("%+v", got)
	}
	if recs, err := s.List(bg, Query{Identity: "a"}); err != nil || len(recs) != 0 {
		t.Fatal(len(recs), err)
	}
}

// A clock that ran ahead and is corrected while the engine runs holds nothing up. What was asked under the wrong clock
// is no answer any more.
func TestClockIsCorrectedWhileRunning(t *testing.T) {
	const ahead = 12 * time.Hour
	c := newClock()
	back := false
	good := replying(goodEntry)
	calls := 0
	e, _ := freshEngine(t, c, fakeBackend(func(ctx context.Context) (Reply, error) {
		if calls++; back {
			c.Advance(-ahead)
			back = false
		}
		return good(ctx)
	}))
	now := c.Now().UnixMilli()
	c.Advance(ahead)
	if rec, _ := ask(e, c, entryPoint, time.Minute); rec.Status != StatusOK || e.ClockLeadMS() != 0 {
		t.Fatal(rec.Status, e.ClockLeadMS())
	}
	back = true
	rec, v := ask(e, c, entryPoint, time.Minute)
	if rec.Status != StatusExpired || v.Allow || !strings.Contains(rec.Error, "clock") {
		t.Fatalf("asked before the correction: %s %q %+v", rec.Status, rec.Error, v)
	}
	if rec, _ = ask(e, c, entryPoint, time.Minute); rec.Status != StatusOK || rec.AskedMS != now || calls != 3 {
		t.Fatalf("%s %q, asked %d ms after, %d calls", rec.Status, rec.Error, rec.AskedMS-now, calls)
	}
	if lead := e.ClockLeadMS(); lead != ahead.Milliseconds() {
		t.Fatalf("lead %d", lead)
	}
	// a small step back does not make time go back
	c.Advance(-MaxClockLeadMS * time.Millisecond)
	if rec, _ = ask(e, c, entryPoint, 2*time.Minute); rec.AskedMS != now {
		t.Fatalf("asked %d ms after", rec.AskedMS-now)
	}
}

// A posture pushed while the clock is set back would hide every newer one, so it is refused.
func TestPushAcrossAClockCorrection(t *testing.T) {
	c := newClock()
	for reads := 1; reads <= 2; reads++ { // before the answer is stamped, before it is stored
		n := 0
		o := testOptions(openTestStore(t, ""), c, nil)
		e := testEngine(t, o)
		e.o.Clock = func() time.Time {
			if n++; n <= reads {
				return c.Now().Add(12 * time.Hour)
			}
			return c.Now()
		}
		rec, v, err := e.Push(t.Context(), PushedPosture{Policy: "p", Instrument: "a", TTL: time.Hour, Answer: json.RawMessage(postureText("normal", true, true, 1))})
		if err == nil || rec.Status != StatusExpired || v.Allow || stored(t, e.o.Store, rec.ID).Status != StatusExpired {
			t.Fatalf("%d: %s %v %+v", reads, rec.Status, err, v)
		}
	}
}

func TestForgetPosturesOfTheFuture(t *testing.T) {
	c := newClock()
	e, _ := freshEngine(t, c, nil)
	var tl Timeline
	rec := pushed(t, e, "normal", true, true)
	tl.Put(rec)
	tl.Forget(rec.VisibleAtMS)
	if _, state := tl.At("p", "a", rec.VisibleAtMS); state != PostureActive {
		t.Fatal("a posture that is visible by then was dropped")
	}
	tl.Forget(rec.VisibleAtMS - 1)
	if _, state := tl.At("p", "a", rec.VisibleAtMS); state != PostureNone {
		t.Fatal(state)
	}
}

// A question the provider cannot have processed costs nothing. Any other failure keeps its reservation, and what the total
// of a day only estimates is told apart from what calls are known to have cost.
func TestFailedCallsAreChargedForWhatMayHaveRun(t *testing.T) {
	c := newClock()
	var reply Reply
	var failure error
	o := testOptions(openTestStore(t, ""), c, fakeBackend(func(context.Context) (Reply, error) { return reply, failure }))
	o.PriceInUSD, o.PriceOutUSD = 1, 1
	e := testEngine(t, o)
	usage := func() Usage {
		u, err := o.Store.Usage(t.Context(), dayStartMS(c.Now().UnixMilli()))
		if err != nil {
			t.Fatal(err)
		}
		return u
	}
	failure = &CallError{Code: "unauthorized", Free: true, Err: errors.New("the api_key was rejected")}
	rec, _ := ask(e, c, entryPoint, time.Minute)
	kept := stored(t, o.Store, rec.ID)
	if rec.Status != StatusError || rec.ErrorCode != "unauthorized" || kept.Error != "unauthorized: the api_key was rejected" || kept.CostUSD == nil || *kept.CostUSD != 0 || usage() != (Usage{}) {
		t.Fatalf("free: %+v, usage %+v", kept, usage())
	}
	failure = &CallError{Code: "provider_error", Err: errors.New("502")}
	rec, _ = ask(e, c, entryPoint, time.Minute)
	kept = stored(t, o.Store, rec.ID)
	if u := usage(); kept.CostUSD != nil || kept.Charge.USD <= 0 || u.Calls != 1 || u.USD != kept.Charge.USD || u.EstimatedUSD != u.USD {
		t.Fatalf("may have run: %+v, usage %+v", kept, u)
	}
	cost := 0.25
	failure, reply = nil, Reply{Text: goodEntry, StopReason: "stop", InTokens: 10, OutTokens: 10, UsageKnown: true, CostUSD: &cost}
	ask(e, c, entryPoint, time.Minute)
	if u := usage(); u.Calls != 2 || u.USD != u.EstimatedUSD+cost {
		t.Fatalf("known cost: %+v", u)
	}
}
