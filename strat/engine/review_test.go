package engine

import (
	"math"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

type fakeReviews struct {
	held  [][3]float64
	calls []ReviewCall
	done  []ReviewResult
}

func (f *fakeReviews) TakeReviews(AdviceSubject, []ReviewOrder) []ReviewCall {
	calls := f.calls
	f.calls = nil
	return calls
}

func (f *fakeReviews) StopHeld(_ AdviceSubject, orderID int64, _ string, wanted, kept, _ float64) {
	f.held = append(f.held, [3]float64{float64(orderID), wanted, kept})
}

func (f *fakeReviews) ReviewDone(_ ReviewCall, r ReviewResult) { f.done = append(f.done, r) }

type reviewRig struct {
	t     *testing.T
	job   *strat.StratJob
	port  *fakeReviews
	od    *ormo.InOutOrder
	price float64
}

// newReviewRig is a job of a paper account (or shadow) with one open long order at 100, filled or waiting.
func newReviewRig(t *testing.T, mode string, filled bool) *reviewRig {
	t.Helper()
	job, _, _ := advisedJob(t, nil)
	state := jobStateOf(job)
	state.Core.SetMode(core.ModeLive)
	state.ConfigView().AIAdvice = &config.AIAdviceConfig{Mode: mode, Review: config.AIAdviceReview{Apply: true}}
	port := &fakeReviews{}
	if err := state.BindReview(mode, port); err != nil {
		t.Fatal(err)
	}
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 7, Sid: int64(job.Ins.ID), Symbol: job.Ins.Symbol, EnterTag: "t", Status: ormo.InOutStatusInit},
		Enter: &ormo.ExOrder{Side: banexg.OdSideBuy, Amount: 1, OrderType: banexg.OdTypeMarket}}
	if filled {
		od.Status, od.Enter.Filled, od.Enter.Average = ormo.InOutStatusFullEnter, 1, 100
	}
	Of(job).SetProjectedOrders([]*ormo.InOutOrder{od}, nil)
	price := job.Env.Close.Get(0)
	return &reviewRig{t: t, job: job, port: port, od: od, price: price}
}

func (r *reviewRig) apply(calls ...ReviewCall) []ReviewResult {
	r.t.Helper()
	r.port.calls, r.port.done = calls, nil
	jobStateOf(r.job).ApplyAdviceReview(r.job, nil)
	if len(r.port.done) != len(calls) {
		r.t.Fatalf("%d of %d calls answered", len(r.port.done), len(calls))
	}
	return r.port.done
}

func (r *reviewRig) exits() []*strat.ExitReq { return Of(r.job).Eng().QueuedExits() }

func (r *reviewRig) stop() float64 {
	if sl := r.od.GetStopLoss(); sl != nil && sl.ExitTrigger != nil {
		return sl.Price
	}
	return 0
}

func entryCall(v advice.Verdict) ReviewCall {
	return ReviewCall{RecordID: "r1", OrderID: 7, Kind: advice.KindEntry, Verdict: v, MinGap: 0.01}
}

func exitCall(v advice.Verdict) ReviewCall {
	c := entryCall(v)
	c.Kind = advice.KindExit
	if v.Allow {
		c.Verdict.Kind = advice.KindExit // as validation returns it
	}
	return c
}

func TestReviewApplyActions(t *testing.T) {
	type want struct {
		effect advice.Effect
		rate   float64 // exit rate of the one request, 0 = none
		stop   float64 // as a share of the price, 0 = none
		reason string
	}
	for name, tc := range map[string]struct {
		filled bool
		call   func(price float64) ReviewCall
		want   want
	}{
		"veto waiting": {false, func(float64) ReviewCall { return entryCall(advice.Verdict{}) }, want{effect: advice.EffectBlocked, rate: 1}},
		"veto filled":  {true, func(float64) ReviewCall { return entryCall(advice.Verdict{}) }, want{effect: advice.EffectExited, rate: 1}},
		"shrink": {false, func(float64) ReviewCall { return entryCall(advice.Verdict{Allow: true, Ratio: 0.25}) },
			want{effect: advice.EffectReduced, rate: 0.75}},
		"never larger": {false, func(float64) ReviewCall { return entryCall(advice.Verdict{Allow: true, Ratio: 3}) },
			want{effect: advice.EffectDropped, reason: reviewNothingToApply}},
		"shrink with stop": {false, func(p float64) ReviewCall {
			return entryCall(advice.Verdict{Allow: true, Ratio: 0.5, StopPrice: p * 0.95})
		}, want{effect: advice.EffectReduced, rate: 0.5, stop: 0.95}},
		"entry stop": {false, func(p float64) ReviewCall {
			return entryCall(advice.Verdict{Allow: true, Ratio: 1, StopPrice: p * 0.95})
		},
			want{effect: advice.EffectStopMoved, stop: 0.95}},
		"stop on the wrong side": {true, func(p float64) ReviewCall { return exitCall(advice.Verdict{Allow: true, StopPrice: p * 1.05}) },
			want{effect: advice.EffectDropped, reason: ReviewStopStale}},
		"stop at the price": {true, func(p float64) ReviewCall { return exitCall(advice.Verdict{Allow: true, StopPrice: p * 0.999}) },
			want{effect: advice.EffectDropped, reason: ReviewStopStale}},
		"stop not a number": {true, func(float64) ReviewCall { return exitCall(advice.Verdict{Allow: true, StopPrice: math.NaN()}) },
			want{effect: advice.EffectDropped, reason: reviewNothingToApply}},
		"tighten": {true, func(p float64) ReviewCall { return exitCall(advice.Verdict{Allow: true, StopPrice: p * 0.98}) },
			want{effect: advice.EffectStopMoved, stop: 0.98}},
		"close": {true, func(float64) ReviewCall { return exitCall(advice.Verdict{Allow: true, Ratio: 1}) },
			want{effect: advice.EffectExited, rate: 1}},
		"reduce": {true, func(float64) ReviewCall { return exitCall(advice.Verdict{Allow: true, Ratio: 0.4}) },
			want{effect: advice.EffectReduced, rate: 0.4}},
		"hold": {true, func(float64) ReviewCall { return exitCall(advice.Verdict{}) },
			want{effect: advice.EffectDropped, reason: reviewNothingToApply}},
		"other order": {true, func(float64) ReviewCall { c := entryCall(advice.Verdict{}); c.OrderID = 8; return c },
			want{effect: advice.EffectDropped, reason: ReviewOrderClosed}},
	} {
		for _, mode := range []string{config.AdvicePaper, config.AdviceShadow} {
			t.Run(mode+"/"+name, func(t *testing.T) {
				r := newReviewRig(t, mode, tc.filled)
				got := r.apply(tc.call(r.price))[0]
				if got.Effect != tc.want.effect || got.Reason != tc.want.reason || got.Hypothetical != (mode == config.AdviceShadow) {
					t.Fatalf("%+v", got)
				}
				if math.Abs(got.Stop-tc.want.stop*r.price) > 1e-9 {
					t.Fatalf("stop %v of %v", got.Stop, r.price)
				}
				reqs := r.exits()
				if mode == config.AdviceShadow {
					if len(reqs) != 0 || r.stop() != 0 {
						t.Fatalf("shadow changed: %d requests, stop %v", len(reqs), r.stop())
					}
					return
				}
				if math.Abs(r.stop()-tc.want.stop*r.price) > 1e-9 {
					t.Fatalf("stop %v of %v", r.stop(), r.price)
				}
				if tc.want.rate == 0 {
					if len(reqs) != 0 {
						t.Fatalf("%+v", reqs[0])
					}
					return
				}
				if len(reqs) != 1 || reqs[0].OrderID != 7 || math.Abs(reqs[0].ExitRate-tc.want.rate) > 1e-12 || reqs[0].Tag != reviewExitTag ||
					reqs[0].Dirt != core.OdDirtLong || reqs[0].CommandID != "ai_review/r1/7" {
					t.Fatalf("%+v", reqs)
				}
			})
		}
	}
}

// The strategy's exits of the bar come first, one answer acts per order and bar, and a stop never gets looser.
func TestReviewApplyOrdering(t *testing.T) {
	veto, closer := entryCall(advice.Verdict{}), exitCall(advice.Verdict{Allow: true, Ratio: 0.5})
	closer.RecordID = "r2"
	for name, exit := range map[string]*strat.ExitReq{
		"by order": {Tag: "own", OrderID: 7}, "all": {Tag: "own"}, "by tag": {Tag: "own", EnterTag: "t"},
		"long side": {Tag: "own", Dirt: core.OdDirtLong},
	} {
		r := newReviewRig(t, config.AdvicePaper, true)
		exit.StratName = r.job.Strat.Name
		if err := Of(r.job).SubmitExit(exit); err != nil {
			t.Fatal(err)
		}
		if got := r.apply(veto)[0]; got.Reason != ReviewStrategyExit || len(r.exits()) != 1 {
			t.Fatal(name, got, len(r.exits()))
		}
	}
	r := newReviewRig(t, config.AdvicePaper, true)
	if err := Of(r.job).SubmitExit(&strat.ExitReq{Tag: "own", StratName: r.job.Strat.Name, Dirt: core.OdDirtShort}); err != nil {
		t.Fatal(err)
	}
	if got := r.apply(veto)[0]; got.Effect != advice.EffectExited {
		t.Fatal("an exit of the other side", got)
	}

	r = newReviewRig(t, config.AdvicePaper, true)
	done := r.apply(closer, veto)
	if done[0].Effect != advice.EffectReduced || done[1].Reason != ReviewSuperseded || len(r.exits()) != 1 {
		t.Fatal("two answers of a bar", done)
	}
	r = newReviewRig(t, config.AdvicePaper, true)
	r.od.ExitTag = "own"
	if got := r.apply(veto)[0]; got.Reason != ReviewExiting || len(r.exits()) != 0 {
		t.Fatal("order already exiting", got)
	}

	// a late stop answer: the stop in force is closer by now, the size part still counts
	r = newReviewRig(t, config.AdvicePaper, true)
	r.apply(exitCall(advice.Verdict{Allow: true, StopPrice: r.price * 0.98}))
	if got := r.apply(exitCall(advice.Verdict{Allow: true, StopPrice: r.price * 0.96}))[0]; got.Reason != ReviewStopStale || r.stop() != r.price*0.98 {
		t.Fatal("loosened", got, r.stop())
	}
	got := r.apply(entryCall(advice.Verdict{Allow: true, Ratio: 0.5, StopPrice: r.price * 0.96}))[0]
	if got.Effect != advice.EffectReduced || got.Reason != ReviewStopStale || got.Stop != 0 || r.stop() != r.price*0.98 {
		t.Fatal("size part of a stale answer", got, r.stop())
	}

	// a waiting limit entry: the stop must lie below the price it fills at, not only below the market
	r = newReviewRig(t, config.AdvicePaper, false)
	r.od.Enter.OrderType, r.od.Enter.Price = banexg.OdTypeLimit, r.price*0.9
	if got := r.apply(entryCall(advice.Verdict{Allow: true, Ratio: 1, StopPrice: r.price * 0.95}))[0]; got.Reason != ReviewStopStale {
		t.Fatal("stop above the limit", got)
	}
}

func TestReviewApplyOptOutAndPosition(t *testing.T) {
	r := newReviewRig(t, config.AdvicePaper, true)
	r.job.Strat.Policy = &config.RunPolicyConfig{Name: r.job.Strat.Name, NoReviewApply: true}
	if got := r.apply(entryCall(advice.Verdict{}))[0]; got.Reason != ReviewOptedOut || len(r.exits()) != 0 {
		t.Fatal(got)
	}
	short := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 7, Short: true, Status: ormo.InOutStatusFullEnter}, Enter: &ormo.ExOrder{Side: banexg.OdSideSell, Filled: 1}}
	r = newReviewRig(t, config.AdvicePaper, true)
	Of(r.job).SetProjectedOrders(nil, []*ormo.InOutOrder{short})
	r.od = short
	r.apply(exitCall(advice.Verdict{Allow: true, StopPrice: r.price * 1.03}))
	if r.stop() != r.price*1.03 {
		t.Fatal("short stop", r.stop())
	}
	r.apply(exitCall(advice.Verdict{Allow: true, Ratio: 1}))
	if reqs := r.exits(); len(reqs) != 1 || reqs[0].Dirt != core.OdDirtShort {
		t.Fatal(reqs)
	}
	Of(r.job).SetWarmUp(true)
	r.port.calls = []ReviewCall{entryCall(advice.Verdict{})}
	jobStateOf(r.job).ApplyAdviceReview(r.job, nil)
	if len(r.port.calls) != 1 {
		t.Fatal("taken during warm-up")
	}
}

// Which run can have its reviews change orders: every run kind against every configuration.
func TestBindReviewMatrix(t *testing.T) {
	type runKind struct {
		name string
		mode core.Mode
		env  core.EnvKind
	}
	kinds := []runKind{{"backtest", core.ModeBacktest, core.EnvProd}, {"paper", core.ModeLive, core.EnvDryRun},
		{"testnet", core.ModeLive, core.EnvTest}, {"real", core.ModeLive, core.EnvProd}}
	for _, kind := range kinds {
		for _, env := range []string{"", core.RunEnvDryRun, core.RunEnvTest, core.RunEnvProd} {
			for _, mode := range []string{config.AdviceOff, config.AdviceShadow, config.AdvicePaper, config.AdviceReplay} {
				for _, apply := range []bool{false, true} {
					for _, bind := range []string{config.AdviceShadow, config.AdvicePaper, config.AdviceReplay} {
						job, _, _ := advisedJob(t, nil)
						state := jobStateOf(job)
						state.Core.SetMode(kind.mode)
						state.Core.SetEnv(kind.env)
						cfg := state.ConfigView()
						cfg.Env = env
						cfg.AIAdvice = &config.AIAdviceConfig{Mode: mode, Review: config.AIAdviceReview{Apply: apply}}
						err := state.BindReview(bind, &fakeReviews{})
						configReal := env == core.RunEnvTest || env == core.RunEnvProd
						want := apply && bind == mode && (kind.name == "backtest" && bind == config.AdviceReplay ||
							kind.name == "paper" && bind != config.AdviceReplay && !configReal)
						if (err == nil) != want {
							t.Fatalf("%s env %q mode %s apply %v bind %s: %v", kind.name, env, mode, apply, bind, err)
						}
					}
				}
			}
		}
	}
	// bound on paper, then the account turns out to be real: nothing is taken
	r := newReviewRig(t, config.AdvicePaper, true)
	for _, env := range []core.EnvKind{core.EnvProd, core.EnvTest} {
		jobStateOf(r.job).Core.SetEnv(env)
		r.port.calls = []ReviewCall{entryCall(advice.Verdict{})}
		jobStateOf(r.job).ApplyAdviceReview(r.job, nil)
		if len(r.port.calls) != 1 || len(r.exits()) != 0 {
			t.Fatal("applied on", env)
		}
	}
}

func TestReviewApplyOffAllocatesNothing(t *testing.T) {
	job, _, _ := advisedJob(t, nil)
	state := jobStateOf(job)
	if n := testing.AllocsPerRun(100, func() { state.ApplyAdviceReview(job, nil) }); n != 0 {
		t.Fatal("allocations", n)
	}
}

func TestNewReviewCall(t *testing.T) {
	b := advice.Bounds{HasStop: true, StopPrice: 90, MinGap: 0.01}
	for name, tc := range map[string]struct {
		kind advice.Kind
		v    advice.Verdict
		asks bool
	}{
		"accept":       {advice.KindEntry, advice.Verdict{Allow: true, Ratio: 1}, false},
		"same stop":    {advice.KindEntry, advice.Verdict{Allow: true, Ratio: 1, StopPrice: 90}, false},
		"skip":         {advice.KindEntry, advice.Verdict{}, true},
		"hold":         {advice.KindExit, advice.Verdict{}, false},
		"exit":         {advice.KindExit, advice.Verdict{Allow: true, Ratio: 1}, true},
		"posture":      {advice.KindPosture, advice.Verdict{}, false},
		"proposal":     {advice.KindPropose, advice.Verdict{}, false},
		"tighter stop": {advice.KindExit, advice.Verdict{Allow: true, StopPrice: 95}, true},
	} {
		if _, asks := NewReviewCall("r", tc.kind, tc.v, b, 0); asks != tc.asks {
			t.Error(name, asks)
		}
	}
	call := ReviewCall{VisibleMS: 150}
	if call.Due(AdviceSubject{BarMS: 100}, 100) || call.Due(AdviceSubject{BarMS: 140}, 100) || !call.Due(AdviceSubject{BarMS: 200}, 100) {
		t.Fatal("due")
	}
}
