package ormo

// A stop that ai_advice.review.apply moved closer stays at least that close while the order lives: a strategy that
// sets its own, looser stop again (every bar, say) leaves the one in force, and may still move it closer.

// ReviewExitTag is the exit and stop tag of what a review did.
const ReviewExitTag = "ai_review"

// Order info of reviews.
const (
	OdInfoReviewStop    = "review_stop"    // the price the stop may not be looser than
	OdInfoReviewRate    = "review_rate"    // the share of the order that stop closes, 0 = all
	OdInfoReviewRecord  = "review_record"  // the advice record that moved it
	OdInfoReviewHeld    = "review_held"    // what a strategy asked for instead: 1 = reported, else not yet
	OdInfoReviewWanted  = "review_wanted"  // the price it asked for, 0 = no stop
	OdInfoReviewActions = "review_actions" // how many actions reviews took on the order
)

// HoldReviewStop remembers the stop a review set on the order.
func (i *InOutOrder) HoldReviewStop(stop *ExitTrigger, recordID string) {
	i.SetInfo(OdInfoReviewStop, stop.Price)
	i.SetInfo(OdInfoReviewRate, stop.Rate)
	i.SetInfo(OdInfoReviewRecord, recordID)
}

// ReleaseReviewStop ends the hold, once the stop has been used up by the part of the order it closes.
func (i *InOutOrder) ReleaseReviewStop() {
	if i.GetInfoFloat64(OdInfoReviewStop) != 0 {
		i.SetInfo(OdInfoReviewStop, nil)
	}
}

// HeldReviewStop returns, once per order, that a looser stop was asked for while a review's was in force.
func (i *InOutOrder) HeldReviewStop() (wanted, kept float64, recordID string, ok bool) {
	if i.GetInfoFloat64(OdInfoReviewHeld) != 2 {
		return 0, 0, "", false
	}
	i.SetInfo(OdInfoReviewHeld, 1)
	return i.GetInfoFloat64(OdInfoReviewWanted), i.GetInfoFloat64(OdInfoReviewStop), i.GetInfoString(OdInfoReviewRecord), true
}

// keepReviewStop applies the hold of a review to a requested stop: keep means the stop in force stays as it is,
// otherwise the returned trigger is the one to set, which is args unless that would be looser than the hold.
func (i *InOutOrder) keepReviewStop(args *ExitTrigger) (next *ExitTrigger, keep bool) {
	floor := i.GetInfoFloat64(OdInfoReviewStop)
	if floor <= 0 {
		return args, false
	}
	partial := func(rate float64) bool { return rate > 0 && rate < 1 }
	looser := func(price float64) bool { return i.Short && price > floor || !i.Short && price < floor }
	held := i.GetInfoFloat64(OdInfoReviewRate)
	if args != nil && args.Price > 0 && !looser(args.Price) && (!partial(args.Rate) || partial(held) && args.Rate >= held) {
		return args, false
	}
	if i.GetInfoFloat64(OdInfoReviewHeld) == 0 {
		wanted := 0.0
		if args != nil {
			wanted = args.Price
		}
		i.SetInfo(OdInfoReviewWanted, wanted)
		i.SetInfo(OdInfoReviewHeld, 2)
	}
	if now := i.GetStopLoss(); now != nil && now.ExitTrigger != nil && now.Price > 0 && !looser(now.Price) {
		return nil, true
	}
	return &ExitTrigger{Price: floor, Rate: held, Tag: ReviewExitTag}, false
}
