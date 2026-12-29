package advice

import (
	"testing"

	llm "github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm/ormo"
)

func reviewRecord(id string, kind llm.Kind) llm.Record {
	return llm.Record{ID: id, Point: llm.Point{Kind: kind}, Mode: llm.ModeShadow, Model: "m", PromptID: string(kind), PromptVersion: "v3",
		Status: llm.StatusOK, ResponseText: `{"confidence":0.8}`, ExpiresAtMS: 1000}
}

func reviewRow(record string, act llm.Effect, ratio float64, at int64, order string) llm.Outcome {
	trigger := "entry"
	return llm.Outcome{ID: record + "/r", RecordID: record, AtMS: at, Act: act, Ratio: ratio, Hypothetical: true, Trigger: trigger,
		Held: 1, OrderRef: llm.OrderRef{ID: order, HistoryKey: "k" + order}}
}

func closedOrder(id int64, profit, rate, entry, exit float64, short bool, exitAt int64) *ormo.InOutOrder {
	return &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id, Status: ormo.InOutStatusFullExit, Short: short, Profit: profit, ProfitRate: rate, ExitAt: exitAt},
		Enter: &ormo.ExOrder{Average: entry, UpdateAt: 500}, Exit: &ormo.ExOrder{Average: exit}}
}

// A veto or a smaller entry is judged by the realised result of the order, only as hypothetical.
func TestScoreEntryReviews(t *testing.T) {
	closed := map[string]*ormo.InOutOrder{
		"k1": closedOrder(1, -10, -0.1, 100, 90, false, 900),
		"k2": closedOrder(2, 20, 0.2, 100, 120, false, 900),
		"k3": closedOrder(3, 5, 0.05, 100, 105, false, 900),
	}
	records := []llm.Record{reviewRecord("a", llm.KindEntry), reviewRecord("b", llm.KindEntry), reviewRecord("c", llm.KindEntry), reviewRecord("d", llm.KindEntry)}
	rows := []llm.Outcome{
		reviewRow("a", llm.EffectBlocked, 0, 100, "1"), // answered before the fill at 500
		reviewRow("b", llm.EffectReduced, 0.5, 200, "2"),
		reviewRow("c", llm.EffectStopMoved, 1, 100, "3"),
		reviewRow("d", llm.EffectBlocked, 0, 100, "4"), // neither open nor closed
	}
	groups := scoreRecords(records, rows, links{closed: closed, open: map[string]bool{}}, true)
	if len(groups) != 1 {
		t.Fatalf("%+v", groups)
	}
	g := groups[0]
	e := g.IfEnforced
	if g.Entries != 4 || g.RefusedAfterGate != 1 || e.WouldBlock != 1 || e.WouldScale != 1 || e.Unchanged != 0 || e.Samples != 2 || e.Judged != 2 ||
		e.MeanProfitRateDiff != nil || e.HitRate != nil || !e.Hypothetical || g.Review == nil || !g.Review.Hypothetical ||
		g.Review.BeforeFill != 3 || g.Review.AfterFill != 0 || g.Review.WouldTighten != 1 || g.Followed.Samples != 0 {
		t.Fatalf("%+v review %+v", g, g.Review)
	}
}

// Of a position the first review that would have acted counts; an exit is taken at the price of its answer.
func TestScorePositionReviews(t *testing.T) {
	closed := map[string]*ormo.InOutOrder{}
	var records []llm.Record
	var rows []llm.Outcome
	add := func(id string, act llm.Effect, ratio float64, at int64, order string, quote float64) {
		records = append(records, reviewRecord(id, llm.KindExit))
		row := reviewRow(id, act, ratio, at, order)
		row.Trigger, row.Quote = "cadence", quote
		rows = append(rows, row)
	}
	// one position, three reviews: the reduction at 200 counts
	closed["k1"] = closedOrder(1, -10, -0.1, 100, 90, false, 900)
	add("a", llm.EffectPassed, 0, 100, "1", 101)
	add("b", llm.EffectReduced, 0.5, 200, "1", 96)
	add("c", llm.EffectExited, 1, 300, "1", 92)
	// a short that was held: unchanged
	closed["k2"] = closedOrder(2, 5, 0.05, 100, 95, true, 900)
	add("d", llm.EffectPassed, 0, 100, "2", 99)
	// closed before the answer
	closed["k3"] = closedOrder(3, -5, -0.05, 100, 95, false, 50)
	add("e", llm.EffectExited, 1, 100, "3", 99)
	// a tighter stop is only counted
	closed["k4"] = closedOrder(4, -5, -0.05, 100, 95, false, 900)
	add("f", llm.EffectStopMoved, 0, 100, "4", 99)
	groups := scoreRecords(records, rows, links{closed: closed, open: map[string]bool{}}, true)
	g := groups[0]
	e := g.IfEnforced
	if g.Entries != 4 || g.Review.Repeated != 2 || g.Review.WouldReduce != 1 || g.Review.WouldExit != 1 || g.Review.WouldTighten != 1 ||
		g.Unscored != 1 || e.Samples != 2 || e.Judged != 1 || e.Unchanged != 1 || e.ProfitDiff != nil {
		t.Fatalf("%+v review %+v", g, g.Review)
	}
	// 30 samples give the figures: half of a long closed at 96 that left at 90
	records, rows = nil, nil
	for i := range 30 {
		order := string(rune('A' + i))
		closed["k"+order] = closedOrder(int64(i), -10, -0.1, 100, 90, false, 900)
		add("r"+order, llm.EffectReduced, 0.5, 100, order, 96)
	}
	g = scoreRecords(records, rows, links{closed: closed, open: map[string]bool{}}, true)[0]
	near(t, "diff", g.Review.Triggers[0].MeanProfitRateDiff, 0.03)
	near(t, "hit rate", g.Review.Triggers[0].HitRate, 1)
}

// A review that was applied has no result to compare with: it is counted, and other reviews of the order it changed are
// left out. Answers that were not applied, and shadow ones, are judged as before.
func TestScoreAppliedReviews(t *testing.T) {
	closed := map[string]*ormo.InOutOrder{
		"k1": closedOrder(1, -10, -0.1, 100, 90, false, 900),
		"k2": closedOrder(2, -10, -0.1, 100, 90, false, 900),
	}
	records := []llm.Record{reviewRecord("veto", llm.KindEntry), reviewRecord("late", llm.KindEntry), reviewRecord("shrink", llm.KindEntry),
		reviewRecord("other", llm.KindExit), reviewRecord("lost", llm.KindEntry)}
	for i := range records {
		records[i].Mode = llm.ModePaper
	}
	records[4].OrderID = "2" // its row is gone: it must not be taken for a posture that was followed
	done := func(record string, act llm.Effect, hypothetical bool, order string) llm.Outcome {
		return llm.Outcome{ID: record + "/a", RecordID: record, AtMS: 200, Act: act, Hypothetical: hypothetical, Trigger: llm.TriggerApply,
			OrderRef: llm.OrderRef{ID: order, HistoryKey: "k" + order}}
	}
	other := reviewRow("other", llm.EffectExited, 1, 100, "1")
	other.Trigger, other.Quote = "cadence", 99
	rows := []llm.Outcome{
		reviewRow("veto", llm.EffectBlocked, 0, 100, "9"), done("veto", llm.EffectBlocked, false, "9"),
		reviewRow("late", llm.EffectBlocked, 0, 100, "2"), done("late", llm.EffectDropped, false, "2"),
		reviewRow("shrink", llm.EffectReduced, 0.5, 100, "1"), done("shrink", llm.EffectReduced, false, "1"),
		other,
	}
	groups := scoreRecords(records, rows, links{closed: closed, open: map[string]bool{}}, true)
	var applied, altered, blocked, samples, unscored, followed int
	for _, g := range groups {
		applied += g.Review.Applied
		altered += g.Review.Altered
		blocked += g.IfEnforced.WouldBlock
		samples += g.IfEnforced.Samples
		unscored += g.Unscored
		followed += g.Followed.Samples
	}
	if applied != 2 || altered != 1 || blocked != 1 || samples != 1 || unscored != 1 || followed != 0 {
		t.Fatalf("applied %d altered %d blocked %d samples %d unscored %d followed %d: %+v", applied, altered, blocked, samples, unscored, followed, groups)
	}
}
