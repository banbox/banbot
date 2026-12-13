package catalog

import (
	"fmt"
	"sort"

	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

// ruleFactsOf is every rule fact of an instrument version as a dated row.
func ruleFactsOf(ins *orm.Instrument) RuleFacts {
	v := func(x float64) *float64 { return &x }
	return RuleFacts{Tick: v(ins.Tick), Lot: v(ins.Lot), QtyStep: v(ins.Rules.QtyStep), MinQty: v(ins.MinQty),
		MaxQty: v(ins.Rules.MaxQty), MinNotional: v(ins.Rules.MinNotional), MinBuyQty: v(ins.Rules.MinBuyQty),
		BuyQtyStep: v(ins.Rules.BuyQtyStep), Multiplier: v(ins.Multiplier), MarginRate: v(ins.MarginRate),
		MaxLeverage: v(ins.MaxLeverage), Maker: v(ins.Maker), Taker: v(ins.Taker)}
}

// RuleVersionSpecsFromMarkets turns the answer of an exgvenue.MarketHistoryProvider into dated rows of venue: each
// market version is built into an instrument the way the live sync builds it (NewInstrument), and its rule facts
// become the row.
func RuleVersionSpecsFromMarkets(venue string, info *banexg.ExgInfo, history map[string][]exgvenue.MarketVersion) ([]RuleVersionSpec, error) {
	symbols := make([]string, 0, len(history))
	for symbol := range history {
		symbols = append(symbols, symbol)
	}
	sort.Strings(symbols)
	var out []RuleVersionSpec
	for _, symbol := range symbols {
		for _, version := range history[symbol] {
			if version.Market == nil || version.FromMS <= 0 {
				return nil, fmt.Errorf("market history of %s: a version needs a market and a time", symbol)
			}
			market := *version.Market
			market.Symbol = symbol
			ins, err := orm.NewInstrument(venue, info, &market)
			if err != nil {
				return nil, fmt.Errorf("market history of %s at %d: %w", symbol, version.FromMS, err)
			}
			out = append(out, RuleVersionSpec{Venue: venue, Symbol: symbol, FromMS: version.FromMS, Facts: ruleFactsOf(ins),
				srcLine: fmt.Sprintf("%s@%d", symbol, version.FromMS)})
		}
	}
	return out, nil
}
