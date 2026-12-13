package live

import (
	"github.com/banbox/banbot/biz"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banexg"
)

// bindTestMarket makes exchange the runtime's only market (label "main", data and trading venue), traded by the
// given accounts, and publishes it on the core state and the catalog as the composition root does.
func bindTestMarket(deps *biz.RuntimeDeps, exchange banexg.BanExchange, accounts ...string) *exgmarket.Markets {
	// a stub that embeds a nil exchange has no metadata: the market then has no venue market type
	marketType := ""
	func() {
		defer func() { _ = recover() }()
		if info := exchange.Info(); info != nil {
			marketType = info.MarketType
		}
	}()
	markets := &exgmarket.Markets{}
	markets.AddMarket(&exgmarket.MarketCtx{Label: "main", Type: marketType, Accounts: accounts}, exchange, exchange)
	deps.Markets = markets
	if deps.Core != nil {
		deps.Core.SetMarkets(markets.Refs())
	}
	if deps.Symbols != nil {
		deps.Symbols.BindMarkets(markets)
	}
	return markets
}
