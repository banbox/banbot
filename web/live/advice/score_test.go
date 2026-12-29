package advice

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"

	llm "github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm/ormo"
)

type fixture struct {
	records  []llm.Record
	outcomes []llm.Outcome
	closed   map[string]*ormo.InOutOrder
}

func (f *fixture) links() links { return links{closed: f.closed, open: map[string]bool{"77": true}} }

// add records a long order that made profit and a posture of the given scale whose only entry it is.
func (f *fixture) add(mode llm.Mode, model string, scale, confidence, profit float64) {
	id := len(f.records) + 1
	orderID := strconv.Itoa(id)
	f.records = append(f.records, llm.Record{ID: "r" + orderID, Point: llm.Point{Kind: llm.KindPosture}, Mode: mode,
		Model: model, PromptID: "posture", PromptVersion: "v2", Status: llm.StatusOK,
		ResponseText: fmt.Sprintf(`{"confidence":%g}`, confidence),
		Verdict:      llm.Verdict{Kind: llm.KindPosture, Allow: scale > 0, AllowLong: scale > 0, Ratio: scale}})
	f.outcomes = append(f.outcomes, outcome("e"+orderID, "r"+orderID, mode == llm.ModeShadow, scale, orderID))
	f.closed[orderID] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: int64(id), Status: ormo.InOutStatusFullExit,
		Profit: profit, ProfitRate: profit / 100}}
}

func outcome(id, record string, shadow bool, scale float64, orderID string) llm.Outcome {
	act := llm.EffectReduced
	switch scale {
	case 0:
		act = llm.EffectBlocked
	case 1:
		act = llm.EffectPassed
	}
	return llm.Outcome{ID: id, RecordID: record, Act: act, Ratio: scale, Hypothetical: shadow, OrderRef: llm.OrderRef{ID: orderID}}
}

func near(t *testing.T, name string, got *float64, want float64) {
	t.Helper()
	if got == nil || math.Abs(*got-want) > 1e-9 {
		text, _ := json.Marshal(got)
		t.Errorf("%s = %s, want %v", name, text, want)
	}
}

// The rates judge restrictions only: right when the order lost, wrong when it won. The same for applied and shadow ones.
func TestScoreHandComputed(t *testing.T) {
	f := &fixture{closed: map[string]*ormo.InOutOrder{}}
	// applied at half size: 20 winners at confidence 0.8, 10 losers at 0.6; 5 winners at full size say nothing
	for range 20 {
		f.add(llm.ModePaper, "a", 0.5, 0.8, 2)
	}
	for range 10 {
		f.add(llm.ModePaper, "a", 0.5, 0.6, -1)
	}
	for range 5 {
		f.add(llm.ModePaper, "a", 1, 0.9, 4)
	}
	// shadow: 20 would be blocked (8 losers, 12 winners), 10 winners halved, 10 winners left alone
	for i := range 20 {
		if i < 8 {
			f.add(llm.ModeShadow, "b", 0, 0.9, -1)
		} else {
			f.add(llm.ModeShadow, "b", 0, 0.9, 2)
		}
		if i < 10 {
			f.add(llm.ModeShadow, "b", 0.5, 0.5, 2)
			f.add(llm.ModeShadow, "b", 1, 0.5, 2)
		}
	}
	groups := scoreRecords(f.records, f.outcomes, f.links(), true)
	if len(groups) != 2 || groups[0].Model != "a" || groups[1].Model != "b" {
		t.Fatalf("groups: %+v", groups)
	}
	a, b := groups[0].Followed, groups[1].IfEnforced
	if a.Samples != 35 || a.Judged != 30 || a.Unchanged != 5 || a.Wins != 25 || groups[0].IfEnforced.Samples != 0 {
		t.Fatalf("followed: %+v", a)
	}
	near(t, "hit_rate", a.HitRate, 10.0/30)
	near(t, "brier", a.Brier, (20*0.64+10*0.16)/30)
	near(t, "mean_profit_rate", a.MeanProfitRate, (20*0.02-10*0.01+5*0.04)/35)
	near(t, "profit_sum", a.ProfitSum, 50)
	// at full size the 20 winners had made 2 more each and the 10 losers lost 1 more each
	near(t, "profit_diff", a.ProfitDiff, -40+10)
	near(t, "mean_profit_rate_diff", a.MeanProfitRateDiff, (-20*0.01+10*0.005)/35)
	if a.Buckets[8].Count != 20 || a.Buckets[8].Hits != 0 || a.Buckets[6].Count != 10 || a.Buckets[6].Hits != 10 {
		t.Errorf("buckets: %+v", a.Buckets)
	}
	if !b.Hypothetical || b.Samples != 40 || b.Judged != 30 || b.WouldBlock != 20 || b.WouldScale != 10 || b.Unchanged != 10 || groups[1].Followed.Samples != 0 {
		t.Fatalf("if enforced: %+v", b)
	}
	near(t, "shadow hit_rate", b.HitRate, 8.0/30)
	near(t, "shadow brier", b.Brier, (8*0.01+12*0.81+10*0.25)/30)
	// blocked: +8*1 - 12*2 = -16; halved: -10*1 = -10
	near(t, "shadow profit_diff", b.ProfitDiff, -26)
	near(t, "shadow mean_profit_rate_diff", b.MeanProfitRateDiff, -0.26/40)

	hidden, _ := json.Marshal(scoreRecords(f.records, f.outcomes, f.links(), false))
	if strings.Contains(string(hidden), "profit_sum") || strings.Contains(string(hidden), "profit_diff") {
		t.Errorf("amounts without share_account_data: %s", hidden)
	}
}

// Reducing winners is wrong, however confident; reducing losers is right.
func TestScoreJudgesHarm(t *testing.T) {
	for _, tc := range []struct {
		profit, hit, brier, diff float64
	}{{10, 0, 0.81, -0.09}, {-10, 1, 0.01, 0.09}, {0, 0, 0.81, 0}} {
		for _, mode := range []llm.Mode{llm.ModeShadow, llm.ModePaper} {
			f := &fixture{closed: map[string]*ormo.InOutOrder{}}
			for range 30 {
				f.add(mode, "a", 0.1, 0.9, tc.profit)
			}
			g := scoreRecords(f.records, f.outcomes, f.links(), false)[0]
			r, diff := g.IfEnforced.rates, g.IfEnforced.MeanProfitRateDiff
			if mode == llm.ModePaper {
				r, diff = g.Followed.rates, g.Followed.MeanProfitRateDiff
			}
			near(t, "hit_rate", r.HitRate, tc.hit)
			near(t, "brier", r.Brier, tc.brier)
			near(t, "diff", diff, tc.diff)
		}
	}
	// entries left alone are counted and never judged
	f := &fixture{closed: map[string]*ormo.InOutOrder{}}
	for range 30 {
		f.add(llm.ModeShadow, "a", 1, 0.9, 10)
	}
	if e := scoreRecords(f.records, f.outcomes, f.links(), false)[0].IfEnforced; e.HitRate != nil || e.Brier != nil || e.Unchanged != 30 || e.Judged != 0 || *e.MeanProfitRateDiff != 0 {
		t.Errorf("%+v", e)
	}
}

// What cannot be judged has a label of its own and is part of no rate.
func TestScoreLabels(t *testing.T) {
	f := &fixture{closed: map[string]*ormo.InOutOrder{}}
	f.add(llm.ModePaper, "a", 0.5, 0.8, 2)
	posture := func(id string, expires int64) llm.Record {
		return llm.Record{ID: id, Point: llm.Point{Kind: llm.KindPosture}, Mode: llm.ModePaper, Model: "a", PromptID: "posture", PromptVersion: "v2", Status: llm.StatusOK, ExpiresAtMS: expires}
	}
	f.records[0].ExpiresAtMS = 50 // old, but its outcome is still there
	f.records = append(f.records, posture("old", 99), posture("new", 100))
	f.outcomes = append(f.outcomes, outcome("open", "r1", false, 0.5, "77"), outcome("refused", "r1", false, 0.5, "78"), outcome("lost", "r1", false, 0.5, ""))
	to := f.links()
	to.keptSince = 100
	g := scoreRecords(f.records, f.outcomes, to, true)[0]
	if g.Pruned != 1 || g.NoOrder != 1 || g.NotClosed != 1 || g.RefusedAfterGate != 1 || g.Unlinked != 1 || g.Entries != 4 || g.Followed.Samples != 1 || g.Decisions != 3 {
		t.Fatalf("%+v", g)
	}
}

func TestScoreSmallSampleAndExclusions(t *testing.T) {
	f := &fixture{closed: map[string]*ormo.InOutOrder{}}
	for range 29 {
		f.add(llm.ModePaper, "a", 0.5, 0.8, 2)
		f.add(llm.ModeShadow, "a", 0, 0.8, 2)
	}
	open := llm.Record{Model: "a", PromptID: "posture", PromptVersion: "v2", Status: llm.StatusOK, OrderID: "999999"}
	none := open
	none.OrderID = ""
	exit := f.records[0]
	exit.ID, exit.Kind, exit.OrderID = "exit", llm.KindExit, "1"
	failed := f.records[0]
	failed.Status = llm.StatusTimeout
	groups := scoreRecords(append(f.records, open, none, exit, failed), f.outcomes, f.links(), true)
	if len(groups) != 1 {
		t.Fatalf("groups: %+v", groups)
	}
	g := groups[0]
	if g.Decisions != 61 || g.NotClosed != 1 || g.NoOrder != 1 || g.Unscored != 1 || g.Followed.Samples != 29 || g.IfEnforced.Samples != 29 {
		t.Fatalf("counts: %+v", g)
	}
	raw, _ := json.Marshal(g)
	for _, field := range []string{"hit_rate", "brier", "buckets", "mean_profit_rate", "profit_sum", "profit_diff"} {
		if strings.Contains(string(raw), `"`+field) {
			t.Errorf("%s shown for 29 samples: %s", field, raw)
		}
	}
}

// One posture decides many entries. Those without an order are counted as what they are.
func TestScoreEntriesOfOnePosture(t *testing.T) {
	f := &fixture{closed: map[string]*ormo.InOutOrder{}}
	f.add(llm.ModePaper, "a", 0.5, 0.8, 2) // order 1
	f.add(llm.ModeShadow, "b", 0, 0.8, -3) // order 2
	f.closed["3"] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 3, Short: true, Status: ormo.InOutStatusFullExit, Profit: -1, ProfitRate: -0.01}}
	f.outcomes = append(f.outcomes,
		outcome("e3", "r1", false, 0.5, "3"),
		outcome("e4", "r1", false, 0.5, "77"), // still open
		outcome("e5", "r1", false, 0, ""),     // refused, there is no order
		outcome("e6", "r1", false, 1, ""),     // let through, its order is not known
		outcome("e7", "r2", true, 0, ""),      // would have been refused, its order is not known
		outcome("e8", "other", false, 1, "1"), // of a decision that is not scored
	)
	groups := scoreRecords(f.records, f.outcomes, f.links(), true)
	if len(groups) != 2 {
		t.Fatalf("groups: %+v", groups)
	}
	a, b := groups[0], groups[1]
	if a.Decisions != 1 || a.Entries != 5 || a.Blocked != 1 || a.Unlinked != 1 || a.NotClosed != 1 || a.NoOrder != 0 ||
		a.Followed.Samples != 2 || a.Followed.Wins != 1 {
		t.Errorf("applied: %+v", a)
	}
	if b.Entries != 2 || b.Blocked != 0 || b.Unlinked != 1 || b.IfEnforced.Samples != 1 || b.IfEnforced.WouldBlock != 1 || b.Followed.Samples != 0 {
		t.Errorf("shadow: %+v", b)
	}
}

// Each entry is judged with the posture of its own order, also when a strategy enters the same instrument again.
func TestScoreHistoryKeyFindsTheRightPosture(t *testing.T) {
	order := func(profit float64) *ormo.InOutOrder {
		return &ormo.InOutOrder{IOrder: &ormo.IOrder{Status: ormo.InOutStatusFullExit, Profit: profit, ProfitRate: profit / 100}}
	}
	posture := func(id, model string) llm.Record {
		return llm.Record{ID: id, Point: llm.Point{Kind: llm.KindPosture}, Mode: llm.ModePaper, Model: model, Status: llm.StatusOK}
	}
	first, second := outcome("e1", "r1", false, 1, "4821000001"), outcome("e2", "r2", false, 1, "4821000002")
	first.HistoryKey, second.HistoryKey = "a|1", "a|2"
	groups := scoreRecords([]llm.Record{posture("r1", "first"), posture("r2", "second")}, []llm.Outcome{first, second},
		links{closed: map[string]*ormo.InOutOrder{"a|1": order(5), "a|2": order(-5), "4821000001": order(-5), "4821000002": order(5)}}, true)
	if len(groups) != 2 || groups[0].Followed.Samples != 1 || groups[0].Followed.Wins != 1 || groups[1].Followed.Samples != 1 || groups[1].Followed.Wins != 0 {
		t.Fatalf("%+v", groups)
	}
}

func TestScoreCountsSharedRefusals(t *testing.T) {
	f := &fixture{closed: map[string]*ormo.InOutOrder{}}
	f.add(llm.ModePaper, "a", 1, 0.8, 2)
	refused := outcome("shared", "r1", false, 0, "")
	refused.Count = 40
	groups := scoreRecords(f.records, append(f.outcomes, refused), f.links(), true)
	if len(groups) != 1 || groups[0].Entries != 41 || groups[0].Blocked != 40 || groups[0].Followed.Samples != 1 {
		t.Fatalf("%+v", groups)
	}
}
