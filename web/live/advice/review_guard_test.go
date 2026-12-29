package advice

import (
	"context"
	"fmt"
	"testing"

	llm "github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm/ormo"
)

// forty scores forty positions or entries that all left at the same price, each with one review.
func forty(kind llm.Kind, trigger string, act llm.Effect, ratio, quote, exit, rate float64, at int64) scoreGroup {
	closed := map[string]*ormo.InOutOrder{}
	var recs []llm.Record
	var rows []llm.Outcome
	for i := range 40 {
		o := fmt.Sprint(i)
		closed["k"+o] = closedOrder(int64(i), rate*100, rate, 100, exit, false, 900)
		recs = append(recs, reviewRecord(trigger+o, kind))
		row := reviewRow(trigger+o, act, ratio, at, o)
		row.Trigger, row.Quote = trigger, quote
		rows = append(rows, row)
	}
	return scoreRecords(recs, rows, links{closed: closed, open: map[string]bool{}}, true)[0]
}

// A hit of a position review means that leaving at the answer was better than the real exit, whether the order won or
// lost.
func TestScoreExitHitIsAboutTheExit(t *testing.T) {
	for _, c := range []struct {
		quote, exit, rate, hits, diff float64
	}{
		{90, 99, -0.01, 0, -0.09},
		{110, 101, 0.01, 1, 0.09},
	} {
		g := forty(llm.KindExit, "cadence", llm.EffectExited, 1, c.quote, c.exit, c.rate, 100)
		if len(g.Review.Triggers) != 1 {
			t.Fatalf("%+v", g.Review)
		}
		row := g.Review.Triggers[0]
		near(t, "hit rate", row.HitRate, c.hits)
		near(t, "difference", row.MeanProfitRateDiff, c.diff)
		if row.Trigger != "cadence" || row.Judged != 40 || g.IfEnforced.HitRate != nil || g.IfEnforced.Brier != nil || g.IfEnforced.Buckets != nil ||
			g.IfEnforced.MeanProfitRateDiff != nil || g.IfEnforced.Samples != 40 {
			t.Fatalf("%+v %+v", row, g.IfEnforced)
		}
	}
}

// Cadence and adverse reviews are never pooled.
func TestScoreTriggersApart(t *testing.T) {
	closed := map[string]*ormo.InOutOrder{}
	var recs []llm.Record
	var rows []llm.Outcome
	for i := range 40 {
		o := fmt.Sprint(i)
		closed["k"+o] = closedOrder(int64(i), -10, -0.1, 100, 90, false, 900)
		for _, trigger := range []string{"cadence", "adverse"} {
			recs = append(recs, reviewRecord(trigger+o, llm.KindExit))
			row := reviewRow(trigger+o, llm.EffectExited, 1, 100, o)
			row.Trigger, row.Quote = trigger, 95
			if trigger == "adverse" {
				row.Quote = 85
			}
			rows = append(rows, row)
		}
	}
	g := scoreRecords(recs, rows, links{closed: closed, open: map[string]bool{}}, true)[0]
	if len(g.Review.Triggers) != 2 || g.Review.Repeated != 0 || g.Entries != 80 {
		t.Fatalf("%+v", g.Review)
	}
	near(t, "adverse", g.Review.Triggers[0].MeanProfitRateDiff, -0.05)
	near(t, "cadence", g.Review.Triggers[1].MeanProfitRateDiff, 0.05)
}

// The short side: leaving earlier at a lower price was better.
func TestScoreExitOfAShort(t *testing.T) {
	closed := map[string]*ormo.InOutOrder{}
	var recs []llm.Record
	var rows []llm.Outcome
	for i := range 30 {
		o := fmt.Sprint(i)
		closed["k"+o] = closedOrder(int64(i), -10, -0.1, 100, 110, true, 900)
		recs = append(recs, reviewRecord("r"+o, llm.KindExit))
		row := reviewRow("r"+o, llm.EffectExited, 1, 100, o)
		row.Trigger, row.Quote = "cadence", 105
		rows = append(rows, row)
	}
	g := scoreRecords(recs, rows, links{closed: closed, open: map[string]bool{}}, true)[0]
	near(t, "difference", g.Review.Triggers[0].MeanProfitRateDiff, 0.05)
	// a part closed before the answer leaves nothing to compare
	rows[0].Held = 0.5
	g = scoreRecords(recs, rows, links{closed: closed, open: map[string]bool{}}, true)[0]
	if g.Unscored != 1 || g.IfEnforced.Samples != 29 {
		t.Fatalf("%+v", g)
	}
}

// An entry review answered after the fill, or after the order closed, is not scored; a tighter stop is counted only.
func TestScoreLateEntryReviews(t *testing.T) {
	for _, at := range []int64{600, 900, 1600} { // filled at 500, closed at 900
		g := forty(llm.KindEntry, "entry", llm.EffectBlocked, 0, 0, 90, -0.1, at)
		if g.IfEnforced.Samples != 0 || g.Unscored != 40 || g.Review.AfterFill != 40 || g.Review.BeforeFill != 0 || g.Entries != 40 || g.IfEnforced.WouldBlock != 0 {
			t.Fatalf("%d: %+v %+v", at, g, g.Review)
		}
	}
	g := forty(llm.KindEntry, "entry", llm.EffectStopMoved, 1, 0, 90, -0.1, 100)
	if g.IfEnforced.Samples != 0 || g.IfEnforced.Unchanged != 0 || g.Review.WouldTighten != 40 || g.Unscored != 0 {
		t.Fatalf("%+v %+v", g, g.Review)
	}
}

type storeService struct {
	Service
	store  llm.Store
	status Status
}

func (s storeService) Store() llm.Store { return s.store }
func (s storeService) Identity() string { return "bot" }
func (s storeService) Status() Status   { return s.status }

// Reviews, however many, do not push postures out of what a score reads, and the score says what it was taken from.
func TestScoreReadsEachKindAndSaysWhatWasLeftOut(t *testing.T) {
	ctx := context.Background()
	store, err := llm.OpenStore(ctx, t.TempDir()+"/advice.sqlite")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	add := func(i int, kind llm.Kind, status llm.Status) {
		rec := llm.Record{ID: fmt.Sprintf("%026d", i), Point: llm.Point{Kind: kind, Account: "acc"}, Identity: "bot", AskedMS: int64(i + 1), Status: "pending"}
		if err := store.Begin(ctx, rec); err != nil {
			t.Fatal(err)
		}
		rec.Status = status
		if err := store.Finish(ctx, &rec, func(r *llm.Record) { r.VisibleAtMS = r.AskedMS }); err != nil {
			t.Fatal(err)
		}
	}
	add(0, llm.KindPosture, llm.StatusOK)
	for i, status := range []llm.Status{llm.StatusOK, llm.StatusOK, llm.StatusOK, llm.StatusOK, llm.StatusTimeout, llm.StatusInvalid, llm.StatusOverBudget} {
		add(i+1, llm.KindEntry, status)
	}
	svc := storeService{store: store, status: Status{Review: &Review{SkippedByKind: map[string]map[string]int64{"entry_review": {"rate": 3}, "exit_review": {"budget": 2}}}}}
	found, _, truncated, err := loadScored(ctx, svc, store, "acc", scoreIn{}, 2, 10)
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[llm.Kind]int{}
	for _, r := range found {
		kinds[r.Kind]++
	}
	if !truncated || kinds[llm.KindPosture] != 1 || kinds[llm.KindEntry] != 2 {
		t.Fatal(kinds, truncated)
	}
	got, err := coverage(ctx, svc, "acc", scoreIn{})
	if err != nil || len(got) != 2 {
		t.Fatal(got, err)
	}
	entry, exit := got[0], got[1]
	if entry.Asked != 6 || entry.Answered != 4 || entry.Timeout != 1 || entry.Failed != 1 || entry.Skipped["rate"] != 3 || exit.Asked != 0 || exit.Skipped["budget"] != 2 {
		t.Fatalf("%+v %+v", entry, exit)
	}
}
