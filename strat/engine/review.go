package engine

import (
	"cmp"
	"fmt"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"go.uber.org/zap"
)

// ai_advice.review.apply lets the answer of a review change an order, and only in ways that lower its risk: close it,
// cut a part of its size, or move its stop closer. This file is the one place that does it, with two operations: an
// exit of that order, and a stop that must be closer than the one in force. It opens, adds and widens nothing, changes
// no leverage, instrument or side, and touches no other order. It runs on the trading goroutine at the main bar of the
// job, after the strategy's own callbacks, so that exits the strategy asked for always come first. It is bound only on
// paper accounts and in a backtest replay, never on a real or testnet one.

const dayMS = int64(24 * time.Hour / time.Millisecond)

// ReviewMinTF is the shortest timeframe whose entries are reviewed; entries decided on another timeframe than the one
// of their job are not reviewed either.
const ReviewMinTF = 5 * time.Minute

// ReviewMaxBars is how many bars of its job's timeframe an answer stays usable after its question, and after it
// became visible: after a gap in the data a later answer is about a market that is gone.
const ReviewMaxBars = 3

// reviewExitTag is the exit and stop tag of what a review did.
const reviewExitTag = ormo.ReviewExitTag

// Why a review did nothing, or less than it asked. The reasons starting with expired_ are answers that came when
// there was nothing risk-reducing left to do with them.
const (
	ReviewOrderClosed    = "expired_order_closed"
	ReviewStopStale      = "expired_stop" // the stop is not closer than the one in force any more, or too close to the price
	ReviewExiting        = "superseded_by_exit"
	ReviewStrategyExit   = "superseded_by_strategy_exit"
	ReviewSuperseded     = "superseded_by_review" // one action per order and bar
	ReviewOptedOut       = "opted_out"
	ReviewRefused        = "refused"       // the order layer did not take the change
	ReviewStale          = "expired_stale" // older than ReviewMaxBars
	ReviewLimit          = "limit_reached" // the cap of the position or of the policy's day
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
	// StopHeld tells once per order that the strategy asked for a looser stop than the one a review set, and the
	// review's stayed: wanted is what it asked for (0 = no stop), kept the one in force.
	StopHeld(sub AdviceSubject, orderID int64, recordID string, wanted, kept, price float64)
}

// ReviewBook is what the order manager of an account knows beyond the order views. A manager without it is judged by
// the views alone.
type ReviewBook interface {
	// ExitPending reports whether an exit of the order was accepted and has not finished.
	ExitPending(od *ormo.InOutOrder) bool
	// MinLot is the smallest amount an order may be left with at the price; 0 is unknown.
	MinLot(od *ormo.InOutOrder, price float64) float64
	// LatestPrice is the price an exit of the order would meet now; 0 is unknown.
	LatestPrice(od *ormo.InOutOrder) float64
	// SetReviewStop replaces the stop of the order and returns nil only once it is confirmed on the order.
	SetReviewStop(od *ormo.InOutOrder, stop *ormo.ExitTrigger, price float64) error
}

// Stale reports whether a call whose question was about the bar that ended at barMS is too old to be taken at sub; tfMS
// is the length of the job's bar, 0 when it has none.
func (c ReviewCall) Stale(sub AdviceSubject, barMS, tfMS int64) bool {
	limit := ReviewMaxBars * tfMS
	return limit > 0 && (sub.BarMS-barMS > limit || sub.NowMS-c.VisibleMS > limit)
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

	cooldownMS          int64
	perPosition, perDay int
	mu                  sync.Mutex // the maps below
	cooling             map[reviewSide]int64
	orders              map[int64]int
	days                map[string]reviewDay
}

// reviewSide is what a veto cools down.
type reviewSide struct {
	policy, instrument string
	short              bool
}

type reviewDay struct {
	day int64
	n   int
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
	cooldown, perPosition, perDay, err := cfg.AIAdvice.Review.ApplyLimits()
	if err != nil {
		return err
	}
	binding := &reviewBinding{adviceBinding: adviceBinding{mode: mode}, reviews: port, cooldownMS: cooldown.Milliseconds(),
		perPosition: perPosition, perDay: perDay, cooling: map[reviewSide]int64{}, orders: map[int64]int{}, days: map[string]reviewDay{}}
	if !s.review.CompareAndSwap(nil, binding) {
		return fmt.Errorf("ai_advice.review.apply: the run has its reviews already")
	}
	return nil
}

// ApplyAdviceReview does what the answers due at this bar of the job ask for. It is called after the strategy's
// callbacks of the bar and before their requests are processed, with the order manager of the job's account. Without
// BindReview it is one pointer read.
func (s *State) ApplyAdviceReview(job *strat.StratJob, book ReviewBook) {
	if s == nil {
		return
	}
	b := s.review.Load()
	if b == nil || job == nil || job.Strat == nil || job.Ins == nil || job.Env == nil || s.Core == nil || s.Core.IsReal() || job.IsWarmUp() {
		return
	}
	// reviews fail open: a panic here leaves the strategy's own requests of the bar to be processed
	defer func() {
		if cause := recover(); cause != nil && b.panics.Add(1) == 1 {
			s.Core.Log().Error("ai_advice.review: applying a review panicked, nothing more of this bar is applied", zap.Any("cause", cause), zap.Stack("stack"))
		}
	}()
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
	s.reportHeldStops(b, job, sub, open)
	var calls []ReviewCall
	// only the port is timed: what follows may wait for the order manager
	s.askAdvice(&b.adviceBinding, func() { calls = b.reviews.TakeReviews(sub, views) })
	if len(calls) > 0 {
		s.applyReviews(b, job, book, sub, open, calls)
	}
}

// reportHeldStops passes on, once per order, that a looser stop of the strategy was held back.
func (s *State) reportHeldStops(b *reviewBinding, job *strat.StratJob, sub AdviceSubject, open []*ormo.InOutOrder) {
	for _, od := range open {
		wanted, kept, record, held := od.HeldReviewStop()
		if held {
			b.reviews.StopHeld(sub, od.ID, record, wanted, kept, job.Env.Close.Get(0))
		}
	}
}

func (s *State) applyReviews(b *reviewBinding, job *strat.StratJob, book ReviewBook, sub AdviceSubject, open []*ormo.InOutOrder, calls []ReviewCall) {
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
		case exitPending(book, od):
			res.Reason = ReviewExiting
		case exitQueued(queued, od):
			res.Reason = ReviewStrategyExit
		case acted[od.ID]:
			res.Reason = ReviewSuperseded
		case b.capped(sub, od):
			res.Reason = ReviewLimit
		default:
			acted[od.ID] = s.applyReview(job, book, od, call, &res)
			if acted[od.ID] {
				b.note(sub, od, res)
			}
		}
		b.reviews.ReviewDone(call, res)
	}
}

// exitPending reports whether an exit of the order is on its way. An exit that finished leaves its size on the order,
// so only the part that has not filled counts.
func exitPending(book ReviewBook, od *ormo.InOutOrder) bool {
	switch {
	case od.ExitTag != "":
		return true
	case book != nil:
		return book.ExitPending(od)
	}
	return od.Exit != nil && od.Exit.Amount-od.Exit.Filled > core.AmtDust
}

// capped reports whether the order, or its policy today, had all the actions it may have.
func (b *reviewBinding) capped(sub AdviceSubject, od *ormo.InOutOrder) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	day := b.days[sub.Policy]
	return max(b.orders[od.ID], int(od.GetInfoFloat64(ormo.OdInfoReviewActions))) >= b.perPosition ||
		day.day == sub.NowMS/dayMS && day.n >= b.perDay
}

// note counts an action against the caps and starts the cooldown of a full close.
func (b *reviewBinding) note(sub AdviceSubject, od *ormo.InOutOrder, res ReviewResult) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := max(b.orders[od.ID], int(od.GetInfoFloat64(ormo.OdInfoReviewActions))) + 1
	b.orders[od.ID] = n
	day := b.days[sub.Policy]
	if day.day != sub.NowMS/dayMS {
		day = reviewDay{day: sub.NowMS / dayMS}
	}
	day.n++
	b.days[sub.Policy] = day
	if res.Hypothetical {
		return
	}
	od.SetInfo(ormo.OdInfoReviewActions, n)
	if (res.Effect == advice.EffectBlocked || res.Effect == advice.EffectExited) && b.cooldownMS > 0 {
		b.cooling[reviewSide{sub.Policy, sub.Instrument, od.Short}] = sub.BarMS + b.cooldownMS
	}
}

// reviewCooling reports whether a review closed an order of this policy, instrument and side so lately that a new
// entry is refused: otherwise a strategy that enters again and a model that says no again would pay fees in a loop.
func (s *State) reviewCooling(job *strat.StratJob, short bool) bool {
	b := s.review.Load()
	if b == nil || job == nil || job.Strat == nil || job.Ins == nil || job.Env == nil {
		return false
	}
	sub := s.adviceSubject(job)
	b.mu.Lock()
	defer b.mu.Unlock()
	until, ok := b.cooling[reviewSide{sub.Policy, sub.Instrument, short}]
	return ok && sub.BarMS < until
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
func (s *State) applyReview(job *strat.StratJob, book ReviewBook, od *ormo.InOutOrder, call ReviewCall, res *ReviewResult) bool {
	res.Filled = od.Enter != nil && od.Enter.Filled > 0
	if res.Filled {
		res.Held = 1
		if od.Exit != nil {
			res.Held = max(0, 1-od.Exit.Filled/od.Enter.Filled)
		}
	}
	cut, stop := reviewAsked(call)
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
	if cut < 1e-6 { // rounding, not a size
		cut = 0
	}
	if cut > 0 {
		cut = wholeCut(book, od, cut, res)
	}
	if stop > 0 && cut < 1 {
		if trigger = closerStop(od, stop, ref, call.MinGap); trigger != nil && book != nil && res.Filled {
			// the market may have moved since the bar closed: a stop it reached, or nearly, would close at once
			if now := book.LatestPrice(od); now > 0 && closerStop(od, stop, now, call.MinGap) == nil {
				trigger = nil
			}
		}
		if trigger == nil {
			res.Reason = ReviewStopStale
		}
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
		if err := setReviewStop(book, od, trigger, ref); err != nil {
			s.Core.Log().Warn("ai_advice.review: the stop was not taken", zap.Int64("order_id", od.ID), zap.Error(err))
			res.Stop, res.Reason = 0, ReviewRefused
			if cut == 0 {
				res.Effect = advice.EffectDropped
				return false
			}
		} else {
			od.HoldReviewStop(trigger, call.RecordID)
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

// reviewAsked is the share of the order the answer asks to close and the new stop it asks for, 0 when none.
func reviewAsked(call ReviewCall) (cut, stop float64) {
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
	return cut, stop
}

// wholeCut closes the whole order when the cut would leave less than can be traded, or next to nothing.
func wholeCut(book ReviewBook, od *ormo.InOutOrder, cut float64, res *ReviewResult) float64 {
	if cut >= 0.99 {
		return 1
	}
	amount := od.HoldAmount()
	if !res.Filled && od.Enter != nil {
		amount = od.Enter.Amount
	}
	if book != nil && amount > 0 {
		if least := book.MinLot(od, res.Price); least > 0 && amount*(1-cut) < least {
			return 1
		}
	}
	return cut
}

// setReviewStop moves the stop and remembers it, so that the strategy cannot loosen it again while the order lives.
func setReviewStop(book ReviewBook, od *ormo.InOutOrder, trigger *ormo.ExitTrigger, price float64) error {
	if book != nil {
		return book.SetReviewStop(od, trigger, price)
	}
	if err := od.SetExitTrigger(ormo.OdInfoStopLoss, trigger, price); err != nil {
		return err
	}
	return nil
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
