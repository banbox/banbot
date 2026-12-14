package market

import (
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banexg"
)

// MarketTypeOf maps an instrument's contract form to the banexg market type (spot / linear / inverse / option)
// the venue session lists it under, "" for an unknown kind. It exists only for the places that compare an
// instrument with a banexg session or market (banexg.ExgInfo.MarketType): everything else works on kind.
func MarketTypeOf(kind string, inverse bool) string {
	switch kind {
	case rule.KindOption:
		return banexg.MarketOption
	case rule.KindPerp, rule.KindFuture:
		if inverse {
			return banexg.MarketInverse
		}
		return banexg.MarketLinear
	case rule.KindSpot:
		return banexg.MarketSpot
	}
	return ""
}
