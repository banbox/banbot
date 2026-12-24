package advice

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func postureText(action string, long, short bool, ratio float64) string {
	data, _ := json.Marshal(Answer{Action: action, AllowLong: &long, AllowShort: &short, Ratio: &ratio, Confidence: 0.5})
	return string(data)
}

func TestReplayRoundTrip(t *testing.T) {
	s, c := openTestStore(t, ""), newClock()
	e := testEngine(t, testOptions(s, c, replying(goodEntry)))
	first, _ := ask(e, c, entryPoint, time.Minute)
	other := entryPoint
	other.Seq = 1
	c.Advance(time.Second)
	failed, _ := ask(e, c, other, -time.Second)
	if failed.Status != StatusExpired {
		t.Fatal(failed.Status)
	}
	var buf bytes.Buffer
	if err := s.Export(context.Background(), &buf, Query{Account: "paper"}); err != nil {
		t.Fatal(err)
	}
	rp, err := LoadReplay(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	list, _ := s.List(context.Background(), Query{})
	got, want := rp.Records(), list
	a, _ := json.Marshal(got)
	b, _ := json.Marshal(want)
	if len(got) != 2 || string(a) != string(b) {
		t.Fatalf("round trip:\n%s\n%s", a, b)
	}

	frozen, _ := entrySnap.Freeze()
	delay, ok := rp.Delay(entryPoint)
	if !ok || delay != first.VisibleAtMS-entryPoint.BarEndMS {
		t.Fatalf("delay %d %v", delay, ok)
	}
	now := entryPoint.BarEndMS + delay
	renamed := entryPoint
	renamed.Account = "backtest"
	if rec, m := rp.Lookup(renamed, frozen, now); m != Exact || rec.ID != first.ID {
		t.Fatalf("exact: %v %s", m, rec.ID)
	}
	for _, at := range []int64{first.VisibleAtMS - 1, first.ExpiresAtMS} {
		if rec, m := rp.Lookup(entryPoint, frozen, at); m != NotInForce || rec.ID != "" {
			t.Fatalf("outside the window: %v %s", m, rec.ID)
		}
	}
	drift := entrySnap
	drift.Account = map[string]any{"exposure": 0.9}
	df, _ := drift.Freeze()
	rec, m := rp.Lookup(entryPoint, df, now)
	if m != Drifted || rec.ID != first.ID {
		t.Fatalf("drifted: %v", m)
	}
	// the recorded stop 95 would move this run's tighter stop away, so it must not apply
	if _, v, err := rec.Apply(Bounds{Side: SideLong, RefPrice: 100, HasStop: true, StopPrice: 97}); err == nil || v != (Verdict{}) {
		t.Fatalf("loosening replay applied: %+v", v)
	}
	if _, v, err := rec.Apply(entryBounds); err != nil || v != first.Verdict {
		t.Fatalf("apply: %+v %v", v, err)
	}
	moved := entrySnap
	moved.Market = map[string]any{"returns": []float64{0.5}}
	mf, _ := moved.Freeze()
	if rec, m := rp.Lookup(entryPoint, mf, now); m != Miss || rec.ID != "" {
		t.Fatalf("other market: %v", m)
	}
	missing := entryPoint
	missing.BarEndMS++
	if _, m := rp.Lookup(missing, frozen, now); m != Miss {
		t.Fatalf("unknown point: %v", m)
	}
	// the expired ask has an empty window: it is recorded, but never in force
	if rec, m := rp.Lookup(other, frozen, failed.VisibleAtMS); m != NotInForce {
		t.Fatalf("failed record: %v %s", m, rec.ID)
	}
	for _, r := range rp.Records() {
		if r.ID == failed.ID {
			if _, v, err := r.Apply(entryBounds); err == nil || v != (Verdict{}) {
				t.Fatal("a failed record applied")
			}
		}
	}

	for name, bad := range map[string]string{
		"garbage":  "{",
		"accounts": buf.String() + strings.Replace(buf.String(), `"account":"paper"`, `"account":"x"`, 1),
		"version":  strings.Replace(buf.String(), `"schema_version":1`, `"schema_version":2`, 1),
		"key":      strings.Replace(buf.String(), `"seq":0`, `"seq":5`, 1),
		"posture":  strings.Replace(buf.String(), `"kind":"entry_review"`, `"kind":"posture"`, 1),
	} {
		if _, err := LoadReplay(strings.NewReader(bad)); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestPostureTimeline(t *testing.T) {
	s, c := openTestStore(t, ""), newClock()
	answers := []string{postureText("normal", true, true, 1), "broken", postureText("long_only", true, false, 0.5)}
	var i int
	o := testOptions(s, c, fakeBackend(func(ctx context.Context) (Reply, error) {
		c.Advance(time.Second) // answered after asking
		r, _ := replying(answers[i])(ctx)
		i++
		return r, nil
	}))
	o.PostureTTL = time.Hour
	e := testEngine(t, o)
	var tl Timeline
	p, _ := PromptFor(KindPosture)
	round := func() Record {
		pt := Point{Kind: KindPosture, Policy: "p1", Instrument: "a", BarEndMS: c.Now().UnixMilli()}
		rec, _ := e.Ask(context.Background(), pt, p, entrySnap, Bounds{}, c.Now().Add(time.Minute))
		tl.Put(rec)
		return rec
	}
	first := round()
	if first.ExpiresAtMS != first.VisibleAtMS+time.Hour.Milliseconds() {
		t.Fatalf("expiry: %+v", first)
	}
	c.Advance(10 * time.Minute)
	if rec := round(); rec.Status != StatusInvalid {
		t.Fatalf("%s", rec.Status)
	}
	if rec, st := tl.At("p1", "a", c.Now().UnixMilli()); st != PostureActive || rec.ID != first.ID {
		t.Fatal("a failed round must keep the earlier posture")
	}
	c.Advance(2 * time.Hour) // gap
	third := round()

	var buf bytes.Buffer
	if err := s.Export(context.Background(), &buf, Query{}); err != nil {
		t.Fatal(err)
	}
	rp, err := LoadReplay(&buf)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []struct {
		at    int64
		want  string
		state PostureState
	}{
		{first.VisibleAtMS - 1, "", PostureNotYetVisible}, {first.VisibleAtMS, first.ID, PostureActive},
		{first.ExpiresAtMS - 1, first.ID, PostureActive}, {first.ExpiresAtMS, "", PostureExpired},
		{third.VisibleAtMS - 1, "", PostureExpired}, {third.VisibleAtMS, third.ID, PostureActive},
	} {
		rec, state := rp.PostureAt("p1", "a", q.at)
		if rec.ID != q.want || state != q.state {
			t.Errorf("replay at %d: %s %d, want %s %d", q.at, rec.ID, state, q.want, q.state)
		}
	}
	if _, st := tl.At("p1", "a", third.VisibleAtMS-1); st != PostureNotYetVisible {
		t.Fatal("visible before the answer")
	}
	if _, st := tl.At("p2", "a", third.VisibleAtMS); st != PostureNone {
		t.Fatal("another policy")
	}
	from, to, ok := rp.Coverage("p1", "a")
	if !ok || from != first.VisibleAtMS || to != third.ExpiresAtMS {
		t.Fatalf("coverage %d %d %v", from, to, ok)
	}

	// a posture for all instruments and one for a single instrument: only what both allow
	push, _, err := e.Push(context.Background(), PushedPosture{Policy: "p1", Instrument: AllInstruments, TTL: time.Minute, SourceRef: "site",
		Answer: json.RawMessage(postureText("short_only", false, true, 0.8))})
	if err != nil {
		t.Fatal(err)
	}
	tl.Put(push)
	rec, st := tl.At("p1", "a", push.VisibleAtMS)
	if _, v, err := rec.Apply(Bounds{}); err != nil || v != rec.Verdict {
		t.Fatalf("apply must keep the combined verdict: %+v %v", v, err)
	}
	if st != PostureActive || rec.Verdict.Allow || rec.Verdict.AllowLong || rec.Verdict.AllowShort || rec.Verdict.Ratio != 0.5 || rec.ExpiresAtMS != push.ExpiresAtMS {
		t.Fatalf("combined: %v %+v", st, rec.Verdict)
	}
	if rec, st := tl.At("p1", "b", push.VisibleAtMS); st != PostureActive || rec.ID != push.ID {
		t.Fatal("wildcard posture")
	}
}

func TestPush(t *testing.T) {
	s, c := openTestStore(t, ""), newClock()
	o := testOptions(s, c, nil)
	o.Mode, o.Budget = ModePush, Budget{}
	e := testEngine(t, o)
	good := PushedPosture{Policy: "p", Instrument: "*", TTL: time.Hour, Answer: json.RawMessage(postureText("no_new", false, false, 0))}
	rec, v, err := e.Push(context.Background(), good)
	if err != nil || v != (Verdict{Kind: KindPosture}) || rec.Status != StatusOK || rec.Mode != ModePush || rec.ExpiresAtMS != rec.VisibleAtMS+3_600_000 {
		t.Fatalf("%v %+v", err, rec)
	}
	for _, ttl := range []time.Duration{0, 3 * time.Hour} {
		bad := good
		bad.TTL = ttl
		if _, _, err := e.Push(context.Background(), bad); err == nil {
			t.Errorf("ttl %s accepted", ttl)
		}
	}
	bad := good
	bad.Answer = json.RawMessage(postureText("normal", true, true, 2))
	if _, v, err := e.Push(context.Background(), bad); err == nil || v != (Verdict{}) {
		t.Fatal("invalid push accepted")
	}
	if list, _ := s.List(context.Background(), Query{Status: StatusInvalid}); len(list) != 1 {
		t.Fatalf("invalid push not recorded: %d", len(list))
	}
}

func TestListPaging(t *testing.T) {
	s, c := openTestStore(t, ""), newClock()
	e := testEngine(t, testOptions(s, c, replying(goodEntry)))
	var ids []string
	for i := range 5 {
		if i%2 == 0 {
			c.Advance(time.Second)
		}
		rec, _ := ask(e, c, entryPoint, time.Minute)
		ids = append(ids, rec.ID)
	}
	var seen []string
	q := Query{Kind: KindEntry, Policy: "p1", Instrument: entryPoint.Instrument, Newest: true, Limit: 2, FromMS: 1, ToMS: 1 << 60}
	for {
		page, err := s.List(context.Background(), q)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		for _, r := range page {
			seen = append(seen, r.ID)
		}
		q.Cursor = page[len(page)-1].ID
	}
	for i := range ids {
		if len(seen) != 5 || seen[i] != ids[4-i] {
			t.Fatalf("%v %v", ids, seen)
		}
	}
}
