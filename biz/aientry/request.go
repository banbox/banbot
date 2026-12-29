// Package aientry turns the question of an AI-proposed entry into the request that is asked, recorded and replayed.
package aientry

import (
	"github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/strat/engine"
)

// Request is the point, input and bounds of a proposal. shareAmounts is ai_advice.share_account_data.
func Request(q engine.ProposalQuestion, shareAmounts bool) (advice.Point, advice.Snapshot, advice.Bounds) {
	pt := advice.Point{Kind: advice.KindPropose, Policy: q.Policy, Account: q.Account, Instrument: q.Instrument,
		TimeFrame: q.TimeFrame, BarEndMS: q.BarMS, Tag: q.Tag, Side: q.Side}
	snap := advice.ProposalSnapshot(advice.ProposalInput{AsOfMS: q.BarMS, Closes: q.Closes, Highs: q.Highs, Lows: q.Lows,
		Volumes: q.Volumes, Facts: q.Facts, EquityKnown: q.EquityKnown, Equity: q.Equity, Available: q.Available,
		Drawdown: q.Drawdown, Currency: q.Currency, ShareAmounts: shareAmounts,
		MayOpenLong: q.MayOpenLong, MayOpenShort: q.MayOpenShort})
	return pt, snap, advice.Bounds{Side: q.Side, RefPrice: q.RefPrice, MinStopDist: q.MinStopDist, MaxStopDist: q.MaxStopDist}
}
