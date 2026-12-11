package entry

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// fakeSoleVenue binds an existing (fake) venue session as the venue sessions of a test session: what
// explicitEntrySession.ensureVenues does over the sessions exg.NewMarkets creates from a configuration.
func fakeSoleVenue(exchange banexg.BanExchange) *exg.Markets {
	return exg.MarketsOf(exchange)
}

// fakeVenueMarkets is the one market of a runtime whose venue is only an identity (no adapter behaviour): tests
// that used to name the runtime's exchange and market type without a session.
func fakeVenueMarkets(id, marketType string) *exg.Markets {
	return exg.MarketsOf(exg.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: id, MarketType: marketType}}))
}

// fakeAccountMarkets is one market over a fake venue session, traded by the given accounts.
func fakeAccountMarkets(exchange banexg.BanExchange, marketType string, accounts ...string) *exg.Markets {
	markets := &exg.Markets{}
	markets.AddMarket(&exg.MarketCtx{Label: "crypto", Type: marketType, Accounts: accounts}, exchange, exchange)
	return markets
}

// The start-up sync of a runtime (Runtime.SyncMarkets, then the contract margin rules) reads the market table of
// every venue session. The live-entry fakes list no instruments of their own: the tests cache the instruments
// they trade in the runtime catalog.
func (e *liveEntryExchange) LoadMarkets(bool, map[string]any) (banexg.MarketMap, *errs.Error) {
	return banexg.MarketMap{}, nil
}
func (e *liveEntryExchange) GetCurMarkets() banexg.MarketMap { return banexg.MarketMap{} }
func (e *liveEntryExchange) GetNetDisable() bool             { return true }
func (e *liveEntryExchange) IsContract(marketType string) bool {
	return banexg.IsContract(marketType)
}
func (e *liveEntryExchange) LoadLeverageBrackets(bool, map[string]any) *errs.Error { return nil }

// The mixed replay fake fabricates every symbol on demand (GetMarket) and lists none.
func (*mixedReplayExchange) LoadMarkets(bool, map[string]any) (banexg.MarketMap, *errs.Error) {
	return banexg.MarketMap{}, nil
}
func (*mixedReplayExchange) GetCurMarkets() banexg.MarketMap                       { return banexg.MarketMap{} }
func (*mixedReplayExchange) GetNetDisable() bool                                   { return true }
func (*mixedReplayExchange) LoadLeverageBrackets(bool, map[string]any) *errs.Error { return nil }

// fakeLabelledMarkets is several markets (label, type pairs) over one fake venue session, as exg.NewMarkets builds
// them from markets that name the same venue and options.
func fakeLabelledMarkets(exchange banexg.BanExchange, labelTypes ...string) *exg.Markets {
	markets := &exg.Markets{}
	for i := 0; i+1 < len(labelTypes); i += 2 {
		markets.AddMarket(&exg.MarketCtx{Label: labelTypes[i], Type: labelTypes[i+1], Accounts: []string{config.DefAcc}}, exchange, exchange)
	}
	return markets
}

func (e *liveEntryExchange) GetExg() *banexg.Exchange {
	return &banexg.Exchange{ExgInfo: e.Info()}
}
