package goods

import (
	"slices"

	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banexg/errs"
)

// marketPairs is the part of a pair list that belongs to one market.
type marketPairs struct {
	deps  *FilterContext
	pairs []string
}

// forMarket scopes the dependencies to one market: filters then read that market's data venue.
func (d *FilterContext) forMarket(market *exgmarket.MarketCtx) *FilterContext {
	scoped := *d
	scoped.Market = market
	scoped.Exchange = market.DataExchange()
	scoped.SkippedPairs = nil
	return &scoped
}

// scoped reports whether the dependencies already name the venue to work on.
func (d *FilterContext) scoped() bool {
	return d.Exchange != nil
}

// marketList returns the markets pair selection runs over.
func (d *FilterContext) marketList() ([]*exgmarket.MarketCtx, *errs.Error) {
	markets := d.Markets
	if markets.Len() == 0 && d.Symbols != nil {
		markets = d.Symbols.Markets()
	}
	if markets.Len() == 0 {
		return nil, errs.NewMsg(core.ErrExgNotInit, "runtime markets are required for pair selection")
	}
	return markets.List(), nil
}

// splitByMarket groups pairs by the market they belong to, markets in label order and pairs in input order. A
// pair no market knows is an error.
func (d *FilterContext) splitByMarket(pairs []string) ([]*marketPairs, *errs.Error) {
	markets, err := d.marketList()
	if err != nil {
		return nil, err
	}
	groups := make(map[string]*marketPairs, len(markets))
	res := make([]*marketPairs, 0, len(markets))
	for _, market := range markets {
		item := &marketPairs{deps: d.forMarket(market)}
		groups[market.Label] = item
		res = append(res, item)
	}
	for _, pair := range pairs {
		// a name is read in every market that lists it (`label@symbol` names one market)
		refs, findErr := d.Symbols.FindMarkets(pair, nil)
		if findErr != nil {
			return nil, findErr
		}
		for _, ref := range refs {
			group := groups[ref.Market.Label]
			if group == nil {
				return nil, errs.NewMsg(core.ErrInvalidSymbol, "%s belongs to market %s, which is not part of this pair selection", pair, ref.Market.Label)
			}
			if !slices.Contains(group.pairs, ref.Symbol) {
				group.pairs = append(group.pairs, ref.Symbol)
			}
		}
	}
	return res, nil
}

// eachMarket runs fn on the pairs of every market and joins the results in market order.
func (d *FilterContext) eachMarket(pairs []string, fn func(deps *FilterContext, pairs []string) ([]string, *errs.Error)) ([]string, *errs.Error) {
	groups, err := d.splitByMarket(pairs)
	if err != nil {
		return nil, err
	}
	res := make([]string, 0, len(pairs))
	for _, group := range groups {
		if len(group.pairs) == 0 {
			continue
		}
		out, fnErr := fn(group.deps, group.pairs)
		if fnErr != nil {
			return nil, fnErr
		}
		res = append(res, out...)
	}
	return res, nil
}
