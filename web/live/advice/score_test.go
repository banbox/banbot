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

func TestScoreHandComputed(t *testing.T) {
	f := &fixture{closed: map[string]*ormo.InOutOrder{}}
	// applied: 20 winners at confidence 0.8 and 10 losers at 0.6
	for range 20 {
		f.add(llm.ModePaper, "a", 1, 0.8, 2)
	}
	for range 10 {
		f.add(llm.ModePaper, "a", 1, 0.6, -1)
	}
	// shadow: 10 would block (4 losers, 6 winners), 10 would halve winners, 10 would leave winners alone
	for i := range 10 {
		if i < 4 {
			f.add(llm.ModeShadow, "b", 0, 0.5, -1)
		} else {
			f.add(llm.ModeShadow, "b", 0, 0.5, 2)
		}
		f.add(llm.ModeShadow, "b", 0.5, 0.5, 2)
		f.add(llm.ModeShadow, "b", 1, 0.5, 2)
	}
	groups := scoreRecords(f.records, f.outcomes, f.closed, true)
	if len(groups) != 2 || groups[0].Model != "a" || groups[1].Model != "b" {
		t.Fatalf("groups: %+v", groups)
	}
	a, b := groups[0].Followed, groups[1].IfEnforced
	if a.Samples != 30 || a.Wins != 20 || groups[0].IfEnforced.Samples != 0 {
		t.Fatalf("followed: %+v", a)
	}
	near(t, "hit_rate", a.HitRate, 20.0/30)
	near(t, "brier", a.Brier, (20*0.04+10*0.36)/30)
	near(t, "mean_profit_rate", a.MeanProfitRate, 0.01)
	near(t, "profit_sum", a.ProfitSum, 30)
	if a.Buckets[8].Count != 20 || a.Buckets[8].Hits != 20 || a.Buckets[6].Count != 10 || a.Buckets[6].Hits != 0 {
		t.Errorf("buckets: %+v", a.Buckets)
	}
	if !b.Hypothetical || b.Samples != 30 || b.WouldBlock != 10 || b.WouldScale != 10 || b.Unchanged != 10 || groups[1].Followed.Samples != 0 {
		t.Fatalf("if enforced: %+v", b)
	}
	// blocking was right for the 4 losers; the 20 orders let through were winners
	near(t, "shadow hit_rate", b.HitRate, 24.0/30)
	near(t, "shadow brier", b.Brier, 0.25)
	// blocked: +4*1 - 6*2 = -8; halved: -10*1 = -10
	near(t, "profit_diff", b.ProfitDiff, -18)
	near(t, "mean_profit_rate_diff", b.MeanProfitRateDiff, -0.18/30)

	hidden, _ := json.Marshal(scoreRecords(f.records, f.outcomes, f.closed, false))
	if strings.Contains(string(hidden), "profit_sum") || strings.Contains(string(hidden), "profit_diff") {
		t.Errorf("amounts without share_account_data: %s", hidden)
	}
}

func TestScoreSmallSampleAndExclusions(t *testing.T) {
	f := &fixture{closed: map[string]*ormo.InOutOrder{}}
	for range 29 {
		f.add(llm.ModePaper, "a", 1, 0.8, 2)
		f.add(llm.ModeShadow, "a", 0, 0.8, 2)
	}
	open := llm.Record{Model: "a", PromptID: "posture", PromptVersion: "v2", Status: llm.StatusOK, OrderID: "999999"}
	none := open
	none.OrderID = ""
	exit := f.records[0]
	exit.ID, exit.Kind, exit.OrderID = "exit", llm.KindExit, "1"
	failed := f.records[0]
	failed.Status = llm.StatusTimeout
	groups := scoreRecords(append(f.records, open, none, exit, failed), f.outcomes, f.closed, true)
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
	groups := scoreRecords(f.records, f.outcomes, f.closed, true)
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
		map[string]*ormo.InOutOrder{"a|1": order(5), "a|2": order(-5), "4821000001": order(-5), "4821000002": order(5)}, true)
	if len(groups) != 2 || groups[0].Followed.Samples != 1 || groups[0].Followed.Wins != 1 || groups[1].Followed.Samples != 1 || groups[1].Followed.Wins != 0 {
		t.Fatalf("%+v", groups)
	}
}

func TestScoreCountsSharedRefusals(t *testing.T) {
	f := &fixture{closed: map[string]*ormo.InOutOrder{}}
	f.add(llm.ModePaper, "a", 1, 0.8, 2)
	refused := outcome("shared", "r1", false, 0, "")
	refused.Count = 40
	groups := scoreRecords(f.records, append(f.outcomes, refused), f.closed, true)
	if len(groups) != 1 || groups[0].Entries != 41 || groups[0].Blocked != 40 || groups[0].Followed.Samples != 1 {
		t.Fatalf("%+v", groups)
	}
}
