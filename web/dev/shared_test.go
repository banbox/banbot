package dev

import (
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banexg"
)

const webFactorConfig = `run_policy:
  - name: MomentumVol
    id: cross-section
    capital_weight: 0.5
    engine: factor
    archive: fixtures/history.jsonl
execution:
  mode: events
data:
  namespace: research-input
`

func fakeVenue(id, marketType string) banexg.BanExchange {
	return exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: id, MarketType: marketType}})
}

func bindTestMarkets(s *DevServer, exchanges ...banexg.BanExchange) *exgmarket.Markets {
	markets := exgmarket.MarketsOf(exchanges...)
	s.Data.Markets = markets
	s.Data.Exchange, s.Data.ExchangeName, s.Data.MarketType = nil, "", ""
	if s.Data.Symbols != nil {
		s.Data.Symbols.BindMarkets(markets)
	}
	return markets
}
