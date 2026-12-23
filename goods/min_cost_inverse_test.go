package goods

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type minCostVenue struct {
	banexg.Venue
	markets banexg.MarketMap
}

func (v *minCostVenue) AllMarkets() banexg.MarketMap { return v.markets }
func (v *minCostVenue) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	return v.markets[symbol], nil
}

// The minimum order of a coin-margined contract is its face value: 1 contract of BTC/USD = 100 USD = 0.002 BTC at
// 50000. Priced as minAmount x price (50000 USD) every symbol was filtered out of the backtest.
func TestMinCostFilterInverseFaceValue(t *testing.T) {
	limits := func() banexg.MarketLimits {
		return banexg.MarketLimits{Amount: banexg.LimitRange{Min: 1}}
	}
	venue := &minCostVenue{markets: banexg.MarketMap{"BTC/USD:BTC": {Symbol: "BTC/USD:BTC", Type: banexg.MarketInverse, Inverse: true, ContractSize: 100, Quote: "USD", Settle: "BTC", Limits: limits()}}}
	vols := []*SymbolVol{{Symbol: "BTC/USD:BTC", Price: 50000}}
	for _, c := range []struct {
		base  string
		stake float64
		keep  bool
	}{{"BTC", 0.0021, true}, {"BTC", 0.0019, false}, {"USD", 101, true}, {"USD", 99, false}} {
		cfg := &config.Config{BaseCurrency: c.base, StakeAmount: c.stake}
		got, skip := filterByMinCostWithRuntime(venue, vols, cfg, false)
		if keep := slices.Contains(got, "BTC/USD:BTC"); keep != c.keep {
			t.Fatalf("base %s stake %v: kept=%v skip=%v", c.base, c.stake, keep, skip)
		}
	}
}
