package runtime

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// These run applying with Hub orders and their projections. The asynchronous sender of a trading run is in
// hub_review_test.go.

const applyTighten = `{"action":"tighten_stop","ratio":null,"stop_price":%s,"confidence":0.6,"reason":"r"}`

// positionRun is a paper run that asks about its position only, holding one of amount 2 (20 steps).
func positionRun(t *testing.T, short bool, answer string, change func(*config.AIAdviceConfig)) *applyRun {
	t.Helper()
	r := newApplyRun(t, config.AdvicePaper, reviewSkipAll, answer, func(a *config.AIAdviceConfig) {
		a.Review.Entries, a.Review.ExitsEvery = false, "1h"
		if change != nil {
			change(a)
		}
	})
	stop := 90.0
	if short {
		stop = 110
	}
	r.entry(t, &strat.EnterReq{Tag: "p", Amount: 2, Short: short, StopLoss: stop})
	r.next(t, 100)
	return r
}

// review asks about the position and applies the answer at the next bar.
func (r *applyRun) review(t *testing.T, n int, price float64) advice.Outcome {
	t.Helper()
	r.s.reviewer.tick()
	r.answered(t, n)
	r.next(t, price)
	rows := r.applied(t, n)
	latest := rows[0]
	for _, row := range rows {
		if row.AtMS > latest.AtMS {
			latest = row
		}
	}
	return latest
}

func TestAdviceApplySecondCut(t *testing.T) {
	for name, short := range map[string]bool{"long": false, "short": true} {
		t.Run(name, func(t *testing.T) {
			r := positionRun(t, short, applyHalve, nil)
			for i, want := range []int64{10, 5} {
				row := r.review(t, i+1, 100)
				r.next(t, 100)
				got := r.steps(t)
				if short {
					got = -got
				}
				if row.Act != advice.EffectReduced || row.Ratio != 0.5 || got != want {
					t.Fatalf("cut %d: %+v, position %d want %d", i+1, row, got, want)
				}
			}
		})
	}
}

// A strategy that moves its take-profit at every bar must not make the owner drop the reviewer's stop, nor the other
// way round.
func TestAdviceApplyStopWithProtectionEdit(t *testing.T) {
	r := positionRun(t, false, fmt.Sprintf(applyTighten, "96"), nil)
	bars := 0
	r.onBar = func() {
		for _, od := range r.open() {
			bars++
			if err := od.SetTakeProfit(&ormo.ExitTrigger{Price: 120 + float64(bars)}); err != nil {
				t.Fatal(err)
			}
		}
	}
	row := r.review(t, 1, 100)
	if row.Act != advice.EffectStopMoved || row.Reason != "" {
		t.Fatalf("%+v", row)
	}
	r.next(t, 100)
	r.next(t, 100)
	od := r.open()[0]
	if sl, tp := od.GetStopLoss(), od.GetTakeProfit(); sl == nil || sl.Price != 96 || tp == nil || tp.Price != 120+float64(bars) {
		t.Fatalf("stop %+v take profit %+v after %d edits", sl, tp, bars)
	}
	r.onBar = nil
	r.next(t, 95)
	r.next(t, 95)
	if r.steps(t) != 0 {
		t.Fatal("the reviewer's stop did not fire", r.steps(t))
	}
}

// A strategy that sets its stop again cannot loosen the one a review set; it may tighten further.
func TestAdviceApplyStopIsHeld(t *testing.T) {
	r := positionRun(t, false, fmt.Sprintf(applyTighten, "96"), nil)
	want := 90.0
	r.onBar = func() {
		for _, od := range r.open() {
			if err := od.SetStopLoss(&ormo.ExitTrigger{Price: want}); err != nil {
				t.Fatal(err)
			}
		}
	}
	r.review(t, 1, 100)
	for range 3 {
		r.next(t, 100)
	}
	r.next(t, 100)
	if sl := r.open()[0].GetStopLoss(); sl.Price != 96 {
		t.Fatal("the stop was loosened", sl.Price)
	}
	var held int
	waitFor(t, "the held stop to be recorded", 10*time.Second, func() bool {
		rows, err := r.s.Store().Outcomes(context.Background(), advice.Query{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		held = 0
		for _, row := range rows {
			if row.Act == advice.EffectStopHeld {
				held++
			}
		}
		return held > 0
	})
	if held != 1 || r.reviewStatus(t).Applied[appliedHeld] != 1 {
		t.Fatal("recorded", held, r.reviewStatus(t).Applied)
	}
	want = 97
	r.next(t, 100)
	r.next(t, 100)
	if sl := r.open()[0].GetStopLoss(); sl.Price != 97 {
		t.Fatal("the strategy could not tighten", sl.Price)
	}
}

func TestAdviceApplyBounds(t *testing.T) {
	t.Run("cap per position", func(t *testing.T) {
		r := positionRun(t, false, applyHalve, func(a *config.AIAdviceConfig) { a.Review.MaxActionsPerPosition = 1 })
		r.review(t, 1, 100)
		if row := r.review(t, 2, 100); row.Act != advice.EffectDropped || row.Reason != "limit_reached" || r.steps(t) != 10 {
			t.Fatalf("%+v, position %d", row, r.steps(t))
		}
	})
	t.Run("late answer", func(t *testing.T) {
		r := positionRun(t, false, reviewExitAll, nil)
		r.s.reviewer.tick()
		r.answered(t, 1)
		r.barAt(t, r.now+5*3600_000, 100) // a gap in the data
		if row := r.applied(t, 1)[0]; row.Act != advice.EffectDropped || row.Reason != "expired_stale" || r.steps(t) != 20 {
			t.Fatalf("%+v, position %d", row, r.steps(t))
		}
	})
	t.Run("stop the price has reached meanwhile", func(t *testing.T) {
		r := positionRun(t, false, fmt.Sprintf(applyTighten, "96"), nil)
		r.s.reviewer.tick()
		r.answered(t, 1)
		r.onBar = func() { r.observe(t, 95, r.now-50) } // the market moved after the bar closed
		r.next(t, 100)
		if row := r.applied(t, 1)[0]; row.Act != advice.EffectDropped || row.Reason != "expired_stop" || r.open()[0].GetStopLoss().Price != 90 {
			t.Fatalf("%+v", row)
		}
	})
	t.Run("cooldown after a veto", func(t *testing.T) {
		r := newApplyRun(t, config.AdvicePaper, reviewSkipAll, reviewHoldIt, func(a *config.AIAdviceConfig) {
			a.Review.ExitsEvery, a.Review.VetoCooldown = "", "90m"
		})
		r.entry(t, &strat.EnterReq{Tag: "a", Amount: 1, StopLoss: 90})
		r.answered(t, 1)
		r.next(t, 100)
		r.next(t, 100)
		if size, reason := r.try(t, "a", false); size != 0 || reason != strat.RejectAdviceCooldown {
			t.Fatal("entered again", size, reason)
		}
		if size, reason := r.try(t, "a", true); size == 0 {
			t.Fatal("the other side is free", reason)
		}
		r.next(t, 100)
		if size, reason := r.try(t, "a", false); size == 0 {
			t.Fatal("the cooldown did not end", reason)
		}
	})
}

// An entry the run does not ask about for its rate limit is noted, so that a replay does not count it as a gap.
func TestAdviceApplyRecordsWhatWasNotAsked(t *testing.T) {
	r := newApplyRun(t, config.AdvicePaper, `{"action":"accept","ratio":null,"stop_price":null,"confidence":0.6,"reason":"r"}`, reviewHoldIt, func(a *config.AIAdviceConfig) { a.Review.ExitsEvery = "" })
	r.entry(t, &strat.EnterReq{Tag: "a", Amount: 1, StopLoss: 90})
	r.entry(t, &strat.EnterReq{Tag: "a", Amount: 1, StopLoss: 90})
	waitFor(t, "the note of the second entry", 10*time.Second, func() bool {
		recs, err := r.s.Store().List(context.Background(), advice.Query{Status: advice.StatusOverBudget})
		if err != nil {
			t.Fatal(err)
		}
		return len(recs) == 1 && recs[0].Error == advice.NotAskedPrefix+reviewSkipRate && recs[0].Seq == 1 && recs[0].Charge == (advice.Usage{})
	})
}

// A cut that would leave next to nothing closes the whole position, as it does in a backtest.
func TestAdviceApplyAlmostWholeCut(t *testing.T) {
	r := positionRun(t, false, `{"action":"reduce","ratio":0.995,"stop_price":null,"confidence":0.6,"reason":"r"}`, nil)
	row := r.review(t, 1, 100)
	r.next(t, 100)
	if got := r.steps(t); row.Act != advice.EffectExited || row.Ratio != 0 || got != 0 {
		t.Fatalf("%+v, position %d", row, got)
	}
}
