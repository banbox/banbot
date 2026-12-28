package engine

import (
	"cmp"
	"fmt"
	"math"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// ai_advice.review.apply lets the answer of a review change an order, and only in ways that lower its risk: close it,
// cut a part of its size, or move its stop closer. This file is the one place that does it, with two operations: an
// exit of that order, and a stop that must be closer than the one in force. It opens, adds and widens nothing, changes
// no leverage, instrument or side, and touches no other order. It runs on the trading goroutine at the main bar of the
// job, after the strategy's own callbacks, so that exits the strategy asked for always come first. It is bound only on
// paper accounts and in a backtest replay, never on a real or testnet one.

// ReviewMinTF is the shortest timeframe whose entries are reviewed; entries decided on another timeframe than the one
// of their job are not reviewed either.
const ReviewMinTF = 5 * time.Minute

// reviewExitTag is the exit and stop tag of what a review did.
const reviewExitTag = "ai_review"

// Why a review did nothing, or less than it asked. The reasons starting with expired_ are answers that came when
// there was nothing risk-reducing left to do with them.
const (
	ReviewOrderClosed    = "expired_order_closed"
	ReviewStopStale      = "expired_stop" // the stop is not closer than the one in force any more, or too close to the price
	ReviewExiting        = "superseded_by_exit"
	ReviewStrategyExit   = "superseded_by_strategy_exit"
	ReviewSuperseded     = "superseded_by_review" // one action per order and bar
	ReviewOptedOut       = "opted_out"
	ReviewRefused        = "refused" // the order layer did not take the change
	reviewNothingToApply = "nothing_to_apply"
)

// ReviewOrder is an open order of a job as a review port sees it: values only.
type ReviewOrder struct {
	ID       int64
	Short    bool
	EnterTag string
	EnterMS  int64 // when it filled, 0 while it has not
}

// ReviewCall is one answer that is due at a bar.
type ReviewCall struct {
	RecordID  string
	OrderID   int64 // 0: no open order of the job is the one of the answer
	Kind      advice.Kind
	Verdict   advice.Verdict
	MinGap    float64 // least distance of a new stop from the price
	VisibleMS int64
}

// ReviewResult is what became of a ReviewCall.
type ReviewResult struct {
	OrderID      int64
	Effect       advice.Effect // blocked (entry vetoed before its fill), exited, reduced, stop_moved or dropped
	Reason       string        // why nothing, or less than asked, was done
	Keep         float64       // share of the order's size left
	Stop         float64       // new stop, 0 = none
	Price        float64       // close of the bar it was taken at
	Held         float64       // share of the filled size still held then, 0 while unfilled
	Filled       bool
	AtMS         int64
	Hypothetical bool // mode shadow: worked out, not done
}

// ReviewPort holds the answers of reviews until the jobs take them. Both methods run on the trading goroutine and must
// answer from memory. An answer is handed over once.
type ReviewPort interface {
	TakeReviews(sub AdviceSubject, orders []ReviewOrder) []ReviewCall
	ReviewDone(call ReviewCall, result ReviewResult)
}

// NewReviewCall is the call an answer of a review makes, false when it asks for nothing (accept, hold, or an answer
// that only repeats the stop in force). b are the bounds the answer was validated against.
func NewReviewCall(recordID string, kind advice.Kind, v advice.Verdict, b advice.Bounds, visibleMS int64) (ReviewCall, bool) {
	if v.StopPrice != 0 && v.StopPrice == b.StopPrice {
		v.StopPrice = 0
	}
	switch kind {
	case advice.KindEntry:
		if v.Allow && v.Ratio == 1 && v.StopPrice == 0 {
			return ReviewCall{}, false
		}
	case advice.KindExit:
		if !v.Allow {
			return ReviewCall{}, false
		}
	default:
		return ReviewCall{}, false
	}
	return ReviewCall{RecordID: recordID, Kind: kind, Verdict: v, MinGap: b.MinGap, VisibleMS: visibleMS}, true
}

// Due reports whether a call whose question was about the bar that ended at barMS is taken at sub: at the first bar
// that closes after that one and is not earlier than the answer, which a replay of the recording finds again.
func (c ReviewCall) Due(sub AdviceSubject, barMS int64) bool {
	return barMS < sub.BarMS && c.VisibleMS <= sub.BarMS
}

// CompareReviewCalls orders the calls due at one bar: reviews of entries first, then by when they became visible.
func CompareReviewCalls(a, b ReviewCall) int {
	return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.VisibleMS, b.VisibleMS), cmp.Compare(a.RecordID, b.RecordID))
}

type reviewBinding struct {
	adviceBinding
	reviews ReviewPort
}

type reviewPointer = atomic.Pointer[reviewBinding]

// BindReview lets the reviews of a run change its orders: once, before the first bar. It takes a port only for a run
// whose ai_advice.review.apply is true and whose mode belongs to it: paper or shadow (worked out, never done) on a
// dry_run trading run, replay in a backtest. A real or testnet account is refused whatever the configuration says.
func (s *State) BindReview(mode string, port ReviewPort) error {
	if s == nil || s.Core == nil || port == nil {
		return fmt.Errorf("ai_advice.review.apply: the run has nothing to bind")
	}
	switch mode {
	case config.AdviceReplay:
		if !s.Core.IsBacktest() {
			return fmt.Errorf("ai_advice.review.apply: mode replay belongs to a backtest")
		}
	case config.AdviceShadow, config.AdvicePaper:
		if !s.Core.IsLive() || s.Core.IsReal() {
			return fmt.Errorf("ai_advice.review.apply: mode %s needs a trading run with env dry_run", mode)
		}
	default:
		return fmt.Errorf("ai_advice.review.apply: mode %q cannot be bound", mode)
	}
	cfg := s.ConfigView()
	// a backtest of a configuration written for a real account replays too: it trades nothing
	if cfg == nil || cfg.AdviceMode() != mode || !cfg.AIAdvice.Review.Apply || mode != config.AdviceReplay && core.RealEnv(cfg.Env) {
		return fmt.Errorf("ai_advice.review.apply: not what the run is configured for")
	}
	if !s.review.CompareAndSwap(nil, &reviewBinding{adviceBinding: adviceBinding{mode: mode}, reviews: port}) {
		return fmt.Errorf("ai_advice.review.apply: the run has its reviews already")
	}
	return nil
}

// ApplyAdviceReview does what the answers due at this bar of the job ask for. It is called after the strategy's
// callbacks of the bar and before their requests are processed. Without BindReview it is one pointer read.
func (s *State) ApplyAdviceReview(job *strat.StratJob) {
	if s == nil {
		return
	}
	b := s.review.Load()
	if b == nil || job == nil || job.Strat == nil || job.Ins == nil || job.Env == nil || s.Core == nil || s.Core.IsReal() || job.IsWarmUp() {
		return
	}
	s.askAdvice(&b.adviceBinding, func() { s.applyReviews(b, job) })
}

func (s *State) applyReviews(b *reviewBinding, job *strat.StratJob) {
	open := job.Orders().List(strat.Both)
	views := make([]ReviewOrder, 0, len(open))
	for _, od := range open {
		view := ReviewOrder{ID: od.ID, Short: od.Short, EnterTag: od.EnterTag}
		if od.Enter != nil && od.Enter.Filled > 0 {
			view.EnterMS = od.RealEnterMS()
		}
		views = append(views, view)
	}
	sub := s.adviceSubject(job)
	calls := b.reviews.TakeReviews(sub, views)
	if len(calls) == 0 {
		return
	}
	queued := Of(job).Eng().QueuedExits()
	out := job.Strat.Policy != nil && job.Strat.Policy.NoReviewApply
	acted := map[int64]bool{}
	for _, call := range calls {
		var od *ormo.InOutOrder
		for _, held := range open {
			if held.ID == call.OrderID && call.OrderID != 0 {
				od = held
				break
			}
		}
		res := ReviewResult{OrderID: call.OrderID, Effect: advice.EffectDropped, Keep: 1, AtMS: sub.NowMS,
			Price: job.Env.Close.Get(0), Hypothetical: b.mode == config.AdviceShadow}
		switch {
		case od == nil || od.Status >= ormo.InOutStatusFullExit:
			res.Reason = ReviewOrderClosed
		case out:
			res.Reason = ReviewOptedOut
		case od.ExitTag != "" || od.Exit != nil && od.Exit.Amount > 0:
			res.Reason = ReviewExiting
		case exitQueued(queued, od):
			res.Reason = ReviewStrategyExit
		case acted[od.ID]:
			res.Reason = ReviewSuperseded
		default:
			acted[od.ID] = s.applyReview(job, od, call, &res)
		}
		b.reviews.ReviewDone(call, res)
	}
}

// exitQueued reports whether a request of the strategy that is waiting to be processed closes part of the order.
func exitQueued(queued []*strat.ExitReq, od *ormo.InOutOrder) bool {
	for _, q := range queued {
		switch {
		case q.Tag == reviewExitTag:
		case q.OrderID != 0:
			if q.OrderID == od.ID {
				return true
			}
		case q.Dirt == core.OdDirtLong && od.Short, q.Dirt == core.OdDirtShort && !od.Short:
		case q.EnterTag == "" || q.EnterTag == od.EnterTag:
			return true
		}
	}
	return false
}

// applyReview works out what a call asks of an open order and, unless the result is hypothetical, does it. It reports
// whether it changed, or would have changed, the order.
func (s *State) applyReview(job *strat.StratJob, od *ormo.InOutOrder, call ReviewCall, res *ReviewResult) bool {
	res.Filled = od.Enter != nil && od.Enter.Filled > 0
	if res.Filled {
		res.Held = 1
		if od.Exit != nil {
			res.Held = max(0, 1-od.Exit.Filled/od.Enter.Filled)
		}
	}
	// cut is the share of the order to close, stop the new stop it asks for
	cut, stop := 0.0, 0.0
	v := call.Verdict
	switch call.Kind {
	case advice.KindEntry:
		if !v.Allow {
			cut = 1
		} else if v.Ratio > 0 && v.Ratio < 1 {
			cut, stop = 1-v.Ratio, v.StopPrice
		} else {
			stop = v.StopPrice
		}
	case advice.KindExit:
		if f, ok := v.CloseFraction(); ok && v.StopPrice == 0 {
			cut = f
		} else if v.Allow {
			stop = v.StopPrice
		}
	}
	var trigger *ormo.ExitTrigger
	ref := res.Price
	if !res.Filled && od.Enter != nil && od.Enter.Price > 0 {
		// a stop of an entry that waits must lie on the losing side of both the price and the price it fills at
		if od.Short {
			ref = max(ref, od.Enter.Price)
		} else {
			ref = min(ref, od.Enter.Price)
		}
	}
	if stop > 0 && cut < 1 {
		if trigger = closerStop(od, stop, ref, call.MinGap); trigger == nil {
			res.Reason = ReviewStopStale
		}
	}
	if cut < 1e-6 { // rounding, not a size
		cut = 0
	}
	if !(cut > 0) && trigger == nil {
		if res.Reason == "" {
			res.Reason = reviewNothingToApply
		}
		return false
	}
	switch {
	case cut >= 1 && !res.Filled:
		res.Effect, res.Keep = advice.EffectBlocked, 0
	case cut >= 1:
		res.Effect, res.Keep = advice.EffectExited, 0
	case cut > 0:
		res.Effect, res.Keep = advice.EffectReduced, 1-cut
	default:
		res.Effect = advice.EffectStopMoved
	}
	if trigger != nil {
		res.Stop = trigger.Price
	}
	if res.Hypothetical {
		return true
	}
	if trigger != nil {
		if err := od.SetExitTrigger(ormo.OdInfoStopLoss, trigger, ref); err != nil {
			res.Stop, res.Reason = 0, ReviewRefused
			if cut == 0 {
				res.Effect = advice.EffectDropped
				return false
			}
		}
	}
	if cut > 0 {
		req := &strat.ExitReq{Tag: reviewExitTag, StratName: job.Strat.Name, OrderID: od.ID, ExitRate: min(cut, 1), Dirt: core.OdDirtLong,
			CommandID: reviewExitTag + "/" + call.RecordID + "/" + strconv.FormatInt(od.ID, 10)}
		if od.Short {
			req.Dirt = core.OdDirtShort
		}
		if err := Of(job).SubmitExit(req); err != nil {
			res.Effect, res.Keep, res.Reason = advice.EffectDropped, 1, ReviewRefused
			return false
		}
	}
	return true
}

// closerStop is the stop trigger that replaces the one of the order with price stop, nil when that would not be
// closer than it, is not on the losing side of price, or is nearer to it than minGap. The other settings of an
// existing stop are kept.
func closerStop(od *ormo.InOutOrder, stop, price, minGap float64) *ormo.ExitTrigger {
	side := advice.SideOf(od.Short)
	bounds := advice.Bounds{Side: side, RefPrice: price, NoStop: true, MinGap: math.Max(minGap, 0)}
	next := ormo.ExitTrigger{}
	if old := od.GetStopLoss(); old != nil && old.ExitTrigger != nil && old.Price > 0 {
		next = *old.ExitTrigger
		bounds.HasStop, bounds.NoStop, bounds.StopPrice = true, false, old.Price
	}
	if advice.CheckTighterStop(bounds, stop) != nil {
		return nil
	}
	next.Price, next.Tag = stop, reviewExitTag
	return &next
}
