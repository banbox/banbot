package opt

import (
	"cmp"
	"math"
	"slices"
	"strconv"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// Reviews acting beside the other ways a strategy enters and leaves: the recording and its replay must agree.

func init() {
	enter := func(s *strat.StratJob, opts ...strat.Opt) {
		reviewCloses.Store(s.Ins.Symbol, s.Env.Close.Get(0))
		if len(s.Orders().List(strat.Both)) == 0 {
			opts = append([]strat.Opt{strat.Tag("in"), strat.StopLoss(s.Env.Close.Get(0) * 0.95)}, opts...)
			_ = s.Enter(strat.Long, opts...)
		}
	}
	aged := func(s *strat.StratJob, od *ormo.InOutOrder) bool {
		return od.Enter.Filled > 0 && s.NowMS()-od.RealEnterMS() >= 8*offTFMS
	}
	leave := func(s *strat.StratJob) {
		for _, od := range s.Orders().List(strat.Both) {
			if aged(s, od) {
				_ = s.Exit(strat.Tag("aged"), strat.OrderID(od.ID))
			}
		}
	}
	make := func(handlers strat.Handlers) strat.FuncMakeStrat {
		return func(*config.RunPolicyConfig) *strat.TradeStrat {
			return &strat.TradeStrat{Spec: strat.Spec{WarmupNum: 20, EachMaxLong: 2}, Handlers: handlers}
		}
	}
	strat.AddStratGroup("offline_reviewkinds", map[string]strat.FuncMakeStrat{
		"batch": make(strat.Handlers{
			OnBar: func(s *strat.StratJob) { reviewCloses.Store(s.Ins.Symbol, s.Env.Close.Get(0)); leave(s) },
			OnBatchJobs: func(jobs []*strat.StratJob) {
				for _, s := range jobs {
					enter(s)
				}
			},
		}),
		"trail": make(strat.Handlers{OnBar: func(s *strat.StratJob) { enter(s, strat.Trail(0, 4)); leave(s) }}),
		"check": make(strat.Handlers{
			OnBar: func(s *strat.StratJob) { enter(s) },
			OnCheckExit: func(s *strat.StratJob, od *ormo.InOutOrder) []strat.Opt {
				if aged(s, od) {
					return []strat.Opt{strat.Tag("aged")}
				}
				return nil
			},
		}),
		"oco": make(strat.Handlers{OnBar: func(s *strat.StratJob) {
			reviewCloses.Store(s.Ins.Symbol, s.Env.Close.Get(0))
			if len(s.Orders().List(strat.Both)) == 0 {
				price := s.Env.Close.Get(0)
				for _, leg := range []struct {
					tag string
					at  float64
				}{{"in", price * 0.999}, {"deep", price * 0.99}} {
					_ = s.Enter(strat.Long, strat.Tag(leg.tag), strat.Limit(leg.at), strat.StopBars(3), strat.OCO("pair"),
						strat.StopLoss(leg.at*0.95))
				}
			}
			leave(s)
		}}),
		// sets its own stop again at every bar
		"trailing_by_hand": make(strat.Handlers{OnBar: func(s *strat.StratJob) {
			enter(s)
			for _, od := range s.Orders().List(strat.Both) {
				_ = od.SetStopLoss(&ormo.ExitTrigger{Price: od.InitPrice * 0.95})
			}
			leave(s)
		}}),
	})
}

func TestReviewApplyBesideStrategyExits(t *testing.T) {
	for _, name := range []string{"batch", "trail", "check", "oco", "trailing_by_hand"} {
		t.Run(name, func(t *testing.T) {
			strategy := "offline_reviewkinds:" + name
			recorded, path := recordReviewsOf(t, strategy, advice.ModeShadow, nil)
			replayed := runOffline(t, strategy, applying(path))
			requireSameRun(t, replayed, recorded)
			r := replayed.adviceReport(t).Reviews
			if r == nil || r.Applied < 5 || r.Miss != 0 || r.Drifted != 0 {
				t.Fatalf("%+v of %d orders", r, len(replayed.orders))
			}
			t.Logf("%+v, %d orders", *r, len(replayed.orders))
		})
	}
}

// Every position question halves the position, then cuts all but half a percent: each cut takes its share of what is
// left, and the last one closes the order instead of leaving next to nothing.
func TestReviewApplyRepeatedCuts(t *testing.T) {
	answers := func(n int, _ float64) string {
		ratio := "0.5"
		if n%3 == 0 {
			ratio = "0.995"
		}
		return `{"action":"reduce","ratio":` + ratio + `,"confidence":0.7,"reason":"r"}`
	}
	recorded, _ := recordReviewsOf(t, reviewStrat, advice.ModeShadow, answers)
	// the parts a cut split off are closed orders of their own, of the same symbol and entry time
	parts := map[string][]*ormo.InOutOrder{}
	for _, od := range recorded.orders {
		key := od.Symbol + strconv.FormatInt(od.EnterAt/1000, 10) // a split part is stamped a millisecond on
		parts[key] = append(parts[key], od)
	}
	halved := 0
	for _, list := range parts {
		slices.SortStableFunc(list, func(a, b *ormo.InOutOrder) int { return cmp.Compare(a.ExitAt, b.ExitAt) })
		left := 0.0
		for _, od := range list {
			left += od.Enter.Filled
		}
		total := left
		for i, od := range list {
			size := od.Enter.Filled
			if size < 0.01*total {
				t.Fatalf("a part of %v of %v was left over", size, total)
			}
			if i < len(list)-1 {
				if math.Abs(size-left/2) > 0.0015 { // the market's amount step is 0.001
					t.Fatalf("part %d of %s is %v, half of the %v left is %v", i, od.Symbol, size, left, left/2)
				}
				halved += min(i, 1)
			}
			left -= size
		}
	}
	if halved == 0 {
		t.Fatal("no second cut")
	}
}

// An entry a paper run passed over for its rate or budget is not a gap of the recording.
func TestReviewReplayNotAsked(t *testing.T) {
	_, path := recordReviews(t, advice.ModeShadow)
	bt, err := newOfflineBackTest(t, reviewStrat, applying(path))
	if err != nil {
		t.Fatal(err)
	}
	reviews := bt.advice.reviews
	var noted int
	for _, got := range reviews.entries { // those that change nothing, so that the run stays the recorded one
		if _, asks := got.call(); !asks {
			got.skipped, noted = true, noted+1
		}
	}
	if err := bt.RunContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := bt.advice.reviewCounts(offStart, offEnd); noted == 0 || got.NotAsked != noted || got.Miss != 0 || got.Drifted != 0 {
		t.Fatalf("%+v of %d notes", got, noted)
	}
}
