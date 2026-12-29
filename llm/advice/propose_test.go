package advice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"
)

var (
	proposePoint  = Point{Kind: KindPropose, Policy: "p1", Account: "paper", Instrument: "spot@BTC/USDT", TimeFrame: "1h", BarEndMS: 1000, Tag: "secret-tag-of-the-strategy"}
	proposeSnap   = Snapshot{AsOfMS: 1000, Market: map[string]any{"returns": []float64{0.01, -0.02}}, Account: map[string]any{"equity_drawdown": 0.1}}
	proposeBounds = Bounds{RefPrice: 100, MinStopDist: 0.01, MaxStopDist: 0.1}
)

const goodProposal = `{"action":"long","ratio":0.5,"stop_price":95,"confidence":0.8,"reason":"ok"}`

func propose(e *Engine, c *clock) (Record, Verdict) {
	p, _ := PromptFor(KindPropose)
	return e.Ask(context.Background(), proposePoint, p, proposeSnap, proposeBounds, c.Now().Add(20*time.Second))
}

func TestProposalRequestHasNoTag(t *testing.T) {
	c := newClock()
	e := testEngine(t, testOptions(openTestStore(t, ""), c, replying(goodProposal)))
	rec, v := propose(e, c)
	if rec.Status != StatusOK || !v.Allow || ReasonCode(rec) != "" {
		t.Fatalf("%+v %+v", rec, v)
	}
	if strings.Contains(rec.InputJSON, "secret-tag") || rec.Tag != proposePoint.Tag {
		t.Fatalf("the tag must stay in the record only: %s", rec.InputJSON)
	}
}

func TestProposalReasonCodes(t *testing.T) {
	answer := func(fields string) fakeBackend {
		return replying(`{` + fields + `,"confidence":0.5,"reason":"x"}`)
	}
	stopped := func(reason string) fakeBackend {
		return func(context.Context) (Reply, error) { return Reply{Text: goodProposal, StopReason: reason}, nil }
	}
	failing := func(err error) fakeBackend { return func(context.Context) (Reply, error) { return Reply{}, err } }
	for _, tc := range []struct {
		name    string
		backend fakeBackend
		status  Status
		code    string
	}{
		{"model says none", answer(`"action":"none"`), StatusOK, CodeModelNone},
		{"not json", replying("long"), StatusInvalid, CodeBadJSON},
		{"nested", replying(`{"action":{}}`), StatusInvalid, CodeBadJSON},
		{"unknown field", answer(`"action":"none","leverage":3`), StatusInvalid, CodeBadField},
		{"wrong type", answer(`"action":1`), StatusInvalid, CodeBadField},
		{"confidence", replying(`{"action":"none","reason":"x"}`), StatusInvalid, CodeBadCommon},
		{"unknown action", answer(`"action":"buy"`), StatusInvalid, CodeBadAction},
		{"no ratio", answer(`"action":"long","stop_price":95`), StatusInvalid, CodeBadRatio},
		{"ratio above one", answer(`"action":"long","ratio":2,"stop_price":95`), StatusInvalid, CodeBadRatio},
		{"no stop", answer(`"action":"long","ratio":1`), StatusInvalid, CodeBadStopSide},
		{"stop on the wrong side", answer(`"action":"long","ratio":1,"stop_price":105`), StatusInvalid, CodeBadStopSide},
		{"stop too near", answer(`"action":"long","ratio":1,"stop_price":99.5`), StatusInvalid, CodeBadStopDistance},
		{"stop too far", answer(`"action":"short","ratio":1,"stop_price":120`), StatusInvalid, CodeBadStopDistance},
		{"stop with none", answer(`"action":"none","stop_price":95`), StatusInvalid, CodeExtraField},
		{"ratio with none", answer(`"action":"none","ratio":0.5`), StatusInvalid, CodeExtraField},
		{"cut off", stopped("length"), StatusInvalid, CodeIncomplete},
		{"refusal", stopped("refusal"), StatusRefused, "refused"},
		{"call error", failing(&CallError{Code: "unauthorized", Err: errors.New("no")}), StatusError, "unauthorized"},
		{"other error", failing(errors.New("boom: bad")), StatusError, "error"},
		{"panic", func(context.Context) (Reply, error) { panic("x") }, StatusError, "error"},
		{"deadline in the call", failing(context.DeadlineExceeded), StatusTimeout, "timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newClock()
			s := openTestStore(t, "")
			e := testEngine(t, testOptions(s, c, tc.backend))
			rec, v := propose(e, c)
			if rec.Status != tc.status || ReasonCode(rec) != tc.code || v.Allow {
				t.Fatalf("status %s code %q error %q verdict %+v", rec.Status, ReasonCode(rec), rec.Error, v)
			}
			stored, err := s.List(context.Background(), Query{ID: rec.ID})
			if err != nil || len(stored) != 1 || ReasonCode(stored[0]) != tc.code {
				t.Fatalf("stored: %v %+v", err, stored)
			}
		})
	}
}

func TestProposalReasonCodesOfCode(t *testing.T) {
	c := newClock()
	o := testOptions(openTestStore(t, ""), c, replying(goodProposal))
	o.Budget = Budget{CallsPerDay: 1, TokensPerDay: 1}
	rec, _ := propose(testEngine(t, o), c)
	if rec.Status != StatusOverBudget || ReasonCode(rec) != "over_budget" {
		t.Fatalf("%+v", rec)
	}
	e := testEngine(t, testOptions(openTestStore(t, ""), c, replying(goodProposal)))
	p, _ := PromptFor(KindPropose)
	rec, _ = e.Ask(context.Background(), proposePoint, p, proposeSnap, proposeBounds, c.Now())
	if rec.Status != StatusExpired || ReasonCode(rec) != "expired" {
		t.Fatalf("%+v", rec)
	}
	// stored after the deadline
	late := fakeBackend(func(context.Context) (Reply, error) {
		c.Advance(time.Minute)
		return Reply{Text: goodProposal, StopReason: "stop"}, nil
	})
	rec, v := propose(testEngine(t, testOptions(openTestStore(t, ""), c, late)), c)
	if rec.Status != StatusTimeout || ReasonCode(rec) != "timeout" || v.Allow {
		t.Fatalf("%+v", rec)
	}
}

// Other kinds keep the error text they had.
func TestReasonCodesLeaveOtherKindsAlone(t *testing.T) {
	c := newClock()
	e := testEngine(t, testOptions(openTestStore(t, ""), c, replying("no")))
	rec, _ := ask(e, c, entryPoint, 20*time.Second)
	if rec.Error != "advice: answer is not a single flat JSON object" {
		t.Fatal(rec.Error)
	}
}

func TestDeclineIsReplayable(t *testing.T) {
	c := newClock()
	s := openTestStore(t, "")
	calls := 0
	e := testEngine(t, testOptions(s, c, fakeBackend(func(context.Context) (Reply, error) { calls++; return Reply{}, nil })))
	p, _ := PromptFor(KindPropose)
	rec := e.Decline(context.Background(), proposePoint, p, proposeSnap, proposeBounds, c.Now().Add(time.Minute), StatusAbandoned, "queue_full")
	if calls != 0 || rec.Status != StatusAbandoned || ReasonCode(rec) != "queue_full" || rec.Charge != (Usage{}) || rec.InputJSON == "" {
		t.Fatalf("%d calls, %+v", calls, rec)
	}
	if u, err := s.ClassUsage(context.Background(), BudgetPropose, "", dayStartMS(c.Now().UnixMilli())); err != nil || u.Calls != 0 || u.Tokens != 0 {
		t.Fatal(u, err)
	}
	rp, err := LoadReplay(strings.NewReader(export(t, s)))
	if err != nil {
		t.Fatal(err)
	}
	delay, ok := rp.Delay(rec.Point)
	if !ok {
		t.Fatal("no delay")
	}
	frozen, err := proposeSnap.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	found, match := rp.Lookup(rec.Point, frozen, rec.BarEndMS+delay)
	if match != Exact || ReasonCode(found) != "queue_full" {
		t.Fatal(match, found)
	}
	if _, _, err := found.Apply(proposeBounds); !errors.Is(err, ErrNoAction) {
		t.Fatal(err)
	}
	for _, status := range []Status{StatusOK, StatusPending, ""} {
		if rec := e.Decline(context.Background(), proposePoint, p, proposeSnap, proposeBounds, c.Now().Add(time.Minute), status, "x"); rec.Status != StatusError || rec.Verdict.Allow {
			t.Fatal(status, rec.Status)
		}
	}
}

// Whatever the answer and the bounds are, an accepted proposal stays inside them.
func FuzzProposalBounds(f *testing.F) {
	f.Add(goodProposal, "", 100.0, 0.01, 0.1)
	f.Add(`{"action":"short","ratio":1,"stop_price":101,"confidence":0,"reason":""}`, "short", 100.0, 0.01, 0.01)
	f.Add(`{"action":"long","ratio":1e-300,"stop_price":1e-300,"confidence":1,"reason":""}`, "long", 1e-300, 0.5, 0.999)
	f.Fuzz(func(t *testing.T, answer, side string, ref, minDist, maxDist float64) {
		b := Bounds{Side: side, RefPrice: ref, MinStopDist: minDist, MaxStopDist: maxDist}
		_, v, err := Validate(KindPropose, []byte(answer), b)
		if err != nil || !v.Allow {
			if v != (Verdict{}) {
				t.Fatalf("a refused answer has a verdict %+v", v)
			}
			return
		}
		ratio, ok := v.EntryScale()
		if !ok || !(ratio > 0 && ratio <= 1) || side != "" && v.Side != side || v.Side != SideLong && v.Side != SideShort {
			t.Fatalf("%+v", v)
		}
		dist := ref - v.StopPrice
		if v.Side == SideShort {
			dist = -dist
		}
		if !(v.StopPrice > 0 && dist > 0 && dist >= (minDist-stopDistSlack)*ref && dist <= (maxDist+stopDistSlack)*ref && maxDist < 1 && minDist > 0) || math.IsNaN(dist) {
			t.Fatalf("stop %g of %g outside [%g,%g]", v.StopPrice, ref, minDist, maxDist)
		}
		var decoded Answer
		if json.Unmarshal([]byte(answer), &decoded) == nil && decoded.Action == "none" {
			t.Fatal("none allowed an entry")
		}
	})
}

// A replayed proposal is found by its bar and input, whenever it was answered.
func TestReplayProposal(t *testing.T) {
	c := newClock()
	s := openTestStore(t, "")
	e := testEngine(t, testOptions(s, c, replying(goodProposal)))
	p, _ := PromptFor(KindPropose)
	// no time to ask: its answer never was in force
	late, _ := e.Ask(context.Background(), proposePoint, p, proposeSnap, proposeBounds, c.Now())
	freeze := func(s Snapshot) Frozen {
		f, err := s.Freeze()
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	drifted, other := proposeSnap, proposeSnap
	drifted.Account = map[string]any{"equity_drawdown": 0.2}
	other.Market = map[string]any{"returns": []float64{0.5}}
	check := func(snap Snapshot, want Match, id string) {
		t.Helper()
		rp, err := LoadReplay(strings.NewReader(export(t, s)))
		if err != nil {
			t.Fatal(err)
		}
		if rec, match := rp.Proposal(proposePoint, freeze(snap)); match != want || rec.ID != id {
			t.Fatalf("%v %q, want %v %q", match, rec.ID, want, id)
		}
	}
	check(proposeSnap, NotInForce, late.ID)
	answered, _ := propose(e, c)
	check(proposeSnap, Exact, answered.ID)
	check(drifted, Drifted, answered.ID)
	check(other, Miss, "")
}

// A stop at exactly a distance limit survives float rounding; one beyond it does not.
func TestProposalStopAtTheLimit(t *testing.T) {
	refused := 0
	for _, ref := range []float64{100, 2000.3, 0.070001, 65432.1, 3.3e-6} {
		b := Bounds{RefPrice: ref, MinStopDist: 0.01, MaxStopDist: 0.05}
		for _, tc := range []struct {
			side string
			dist float64
			ok   bool
		}{{"long", 0.05, true}, {"long", 0.01, true}, {"short", 0.05, true}, {"short", 0.01, true},
			{"long", 0.0500001, false}, {"long", 0.0099999, false}, {"short", 0.0500001, false}, {"short", 0.0099999, false}} {
			stop := ref * (1 - tc.dist)
			if tc.side == "short" {
				stop = ref * (1 + tc.dist)
			}
			if d := math.Abs(ref - stop); tc.ok && (d > b.MaxStopDist*ref || d < b.MinStopDist*ref) {
				refused++ // an exact comparison would refuse it
			}
			answer := fmt.Sprintf(`{"action":%q,"ratio":1,"stop_price":%s,"confidence":0.5,"reason":"x"}`, tc.side, strconv.FormatFloat(stop, 'g', -1, 64))
			_, v, err := Validate(KindPropose, []byte(answer), b)
			if (err == nil && v.Allow) != tc.ok {
				t.Errorf("ref %g %s %g: %v", ref, tc.side, tc.dist, err)
			}
		}
	}
	if refused == 0 {
		t.Fatal("no case exercises the rounding")
	}
}
