package runtime

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

const (
	applyHalve = `{"action":"reduce","ratio":0.5,"stop_price":null,"confidence":0.6,"reason":"r"}`
	applyStop  = `{"action":"accept","ratio":null,"stop_price":95,"confidence":0.6,"reason":"r"}`
)

// applyRun is a paper run with review.apply on whose job has bars.
type applyRun struct {
	*adviceRun
	model *scriptedModel
	onBar func() // the strategy's part of the next bars
}

func newApplyRun(t *testing.T, mode, entry, exit string, change func(*config.AIAdviceConfig)) *applyRun {
	t.Helper()
	x := newAdviceRun(t, mode, reviewing(func(a *config.AIAdviceConfig) {
		a.Review.Apply = true
		if change != nil {
			change(a)
		}
	}))
	model := x.bindReview(t)
	model.reply = byKind(model, entry, exit)
	r := &applyRun{adviceRun: x, model: model}
	r.tick(t)
	r.barAt(t, adviceT0+3600_000, 100)
	return r
}

// barAt runs one bar of the job as the trader does: the orders are refreshed, the reviews that are due apply and the
// requests are processed.
func (r *applyRun) barAt(t *testing.T, ms int64, price float64) {
	t.Helper()
	r.at(t, ms, price)
	if err := r.job.Env.OnBar(ms-3600_000, price, price, price, price, 1, price, 1, 1); err != nil {
		t.Fatal(err)
	}
	if err := r.manager.UpdateByDataSeries(nil, nil); err != nil {
		t.Fatal(err)
	}
	engine.Of(r.job).Eng().InitBar(r.open())
	if r.onBar != nil {
		r.onBar()
	}
	book, _ := r.manager.(engine.ReviewBook) // as the trader passes it
	r.rt.Strategies.ApplyAdviceReview(r.job, book)
	if _, _, err := r.manager.ProcessOrders(r.job); err != nil {
		t.Fatal(err)
	}
}

func (r *applyRun) open() []*ormo.InOutOrder {
	rows, lock := r.rt.Orders.GetOpenODs("default")
	lock.Lock()
	defer lock.Unlock()
	var out []*ormo.InOutOrder
	for _, od := range rows {
		if od.Status < ormo.InOutStatusFullExit {
			out = append(out, od)
		}
	}
	slices.SortFunc(out, func(a, b *ormo.InOutOrder) int { return int(a.ID - b.ID) })
	return out
}

// next runs the bar after the current one.
func (r *applyRun) next(t *testing.T, price float64) { t.Helper(); r.barAt(t, r.now+3600_000, price) }

// answered waits for n reviews and returns the apply rows, newest first.
func (r *applyRun) answered(t *testing.T, n int) {
	t.Helper()
	r.reviewed(t, n)
	waitFor(t, "the reviewer to rest", 10*time.Second, func() bool {
		st := r.reviewStatus(t)
		return st.OK+st.Failed >= int64(n)
	})
}

// applied waits for n rows of what was done with the answers.
func (r *applyRun) applied(t *testing.T, n int) []advice.Outcome {
	t.Helper()
	var rows []advice.Outcome
	waitFor(t, "what was applied to be recorded", 10*time.Second, func() bool {
		all, err := r.s.Store().Outcomes(context.Background(), advice.Query{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		rows = slices.DeleteFunc(all, func(o advice.Outcome) bool { return o.Trigger != advice.TriggerApply })
		return len(rows) >= n
	})
	return rows
}

func (r *applyRun) effect(t *testing.T, id string, want advice.Effect) {
	t.Helper()
	waitFor(t, "the effect "+string(want), 10*time.Second, func() bool {
		recs, err := r.s.Store().List(context.Background(), advice.Query{ID: id})
		if err != nil || len(recs) != 1 {
			t.Fatal(recs, err)
		}
		return recs[0].Effect == want
	})
}

func TestAdviceApplyEntries(t *testing.T) {
	market := func() *strat.EnterReq { return &strat.EnterReq{Tag: "a", Amount: 1, StopLoss: 90} }
	limit := func() *strat.EnterReq {
		return &strat.EnterReq{Tag: "l", Amount: 1, OrderType: core.OrderTypeLimit, Limit: 90, StopBars: 50}
	}
	for name, tc := range map[string]struct {
		answer  string
		req     *strat.EnterReq
		effect  advice.Effect
		steps   int64 // position after
		stop    float64
		applied string
	}{
		"veto of a filled entry":  {reviewSkipAll, market(), advice.EffectExited, 0, 0, appliedClose},
		"veto of a waiting entry": {reviewSkipAll, limit(), advice.EffectBlocked, 0, 0, appliedVeto},
		"shrink":                  {applyHalve, market(), advice.EffectReduced, 5, 90, appliedShrink},
		"tighter stop":            {applyStop, market(), advice.EffectStopMoved, 10, 95, appliedStop},
	} {
		for _, mode := range []string{config.AdvicePaper, config.AdviceShadow} {
			t.Run(mode+"/"+name, func(t *testing.T) {
				r := newApplyRun(t, mode, tc.answer, reviewHoldIt, func(a *config.AIAdviceConfig) { a.Review.ExitsEvery = "" })
				req := *tc.req
				od := r.entry(t, &req)
				r.answered(t, 1)
				before := r.steps(t)
				r.next(t, 100)
				row := r.applied(t, 1)[0]
				if row.Act != tc.effect || row.OrderRef.ID == "" || row.Hypothetical != (mode == config.AdviceShadow) {
					t.Fatalf("%+v", row)
				}
				st := r.reviewStatus(t)
				if st.Apply != mode || st.Applied[tc.applied] != 1 || len(st.Dropped) != 0 {
					t.Fatalf("%+v", st)
				}
				if mode == config.AdviceShadow {
					r.effect(t, row.RecordID, advice.EffectNone)
					if r.steps(t) != before || before != 0 && (len(r.open()) != 1 || r.open()[0].GetStopLoss().Price != 90) || before == 0 && len(r.open()) != 1 {
						t.Fatal("shadow changed an order")
					}
					return
				}
				r.effect(t, row.RecordID, tc.effect)
				r.next(t, 100)
				if got := r.steps(t); got != tc.steps {
					t.Fatalf("position %d, want %d", got, tc.steps)
				}
				if tc.effect == advice.EffectBlocked {
					r.next(t, 80) // the cancelled order never fills
					if r.steps(t) != 0 || len(r.open()) != 0 {
						t.Fatal("the vetoed order lives on", od.ID, r.steps(t))
					}
				}
				if tc.stop > 0 {
					if got := r.open()[0].GetStopLoss().Price; got != tc.stop {
						t.Fatal("stop", got)
					}
					r.next(t, tc.stop-1)
					r.next(t, tc.stop-1)
					if r.steps(t) != 0 {
						t.Fatal("the stop did not fire", r.steps(t))
					}
				}
			})
		}
	}
}

func TestAdviceApplyPositions(t *testing.T) {
	for name, tc := range map[string]struct {
		answer string
		steps  int64
	}{
		"close":   {reviewExitAll, 0},
		"reduce":  {applyHalve, 5},
		"tighten": {`{"action":"tighten_stop","ratio":null,"stop_price":96,"confidence":0.6,"reason":"r"}`, 10},
	} {
		t.Run(name, func(t *testing.T) {
			r := newApplyRun(t, config.AdvicePaper, reviewSkipAll, tc.answer, func(a *config.AIAdviceConfig) {
				a.Review.Entries, a.Review.ExitsEvery = false, "1h"
			})
			od := r.entry(t, &strat.EnterReq{Tag: "p", Amount: 1, StopLoss: 90})
			r.next(t, 100)
			r.s.reviewer.tick()
			r.answered(t, 1)
			if r.steps(t) != 10 {
				t.Fatal("applied before the next bar")
			}
			r.next(t, 100)
			row := r.applied(t, 1)[0]
			r.next(t, 100)
			if r.steps(t) != tc.steps || row.OrderRef.ID == "" || row.Held != 1 {
				t.Fatalf("position %d, row %+v of order %d", r.steps(t), row, od.ID)
			}
			if name == "tighten" && r.open()[0].GetStopLoss().Price != 96 {
				t.Fatal("stop", r.open()[0].GetStopLoss().Price)
			}
		})
	}
}

// A failed question and an order that is gone leave everything as the strategy has it.
func TestAdviceApplyFailsOpen(t *testing.T) {
	r := newApplyRun(t, config.AdvicePaper, reviewSkipAll, reviewExitAll, func(a *config.AIAdviceConfig) { a.Review.ExitsEvery = "" })
	r.model.reply = func(context.Context) (advice.Reply, error) { return advice.Reply{}, errors.New("provider down") }
	r.entry(t, &strat.EnterReq{Tag: "a", Amount: 1})
	waitFor(t, "the failure", 10*time.Second, func() bool { return r.reviewStatus(t).Failed == 1 })
	r.next(t, 100)
	if st := r.reviewStatus(t); r.steps(t) != 10 || len(st.Applied)+len(st.Dropped) != 0 {
		t.Fatalf("%d %+v", r.steps(t), st)
	}

	r = newApplyRun(t, config.AdvicePaper, reviewSkipAll, reviewExitAll, func(a *config.AIAdviceConfig) { a.Review.ExitsEvery = "" })
	od := r.entry(t, &strat.EnterReq{Tag: "a", Amount: 1})
	r.answered(t, 1)
	if _, err := r.manager.ExitOrder(od, &strat.ExitReq{CommandID: "own", Tag: "own"}); err != nil {
		t.Fatal(err)
	}
	r.next(t, 100)
	row := r.applied(t, 1)[0]
	if row.Act != advice.EffectDropped || row.Reason != engine.ReviewOrderClosed || r.reviewStatus(t).Dropped[engine.ReviewOrderClosed] != 1 {
		t.Fatalf("%+v", row)
	}
	r.effect(t, row.RecordID, advice.EffectDropped)
}

// Off by default: without review.apply nothing is bound, and a real account refuses to bind.
func TestAdviceApplyIsOffByDefault(t *testing.T) {
	x := newAdviceRun(t, config.AdvicePaper, reviewing(nil))
	x.bindReview(t)
	if st := x.reviewStatus(t); st.Apply != "" || x.s.reviewer.apply != "" {
		t.Fatalf("%+v", st)
	}
	for _, env := range []core.EnvKind{core.EnvProd, core.EnvTest} {
		x = newAdviceRun(t, config.AdvicePaper, reviewing(func(a *config.AIAdviceConfig) { a.Review.Apply = true }))
		x.rt.Core.SetEnv(env)
		if err := bindAdviceService(x.rt, adviceSetup{backend: x.model, review: x.model}); err != nil || x.rt.Advice() != nil {
			t.Fatal("a service on", env, err)
		}
		x.rt.Core.SetEnv(core.EnvDryRun)
	}
}
