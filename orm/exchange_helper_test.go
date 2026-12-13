package orm

import (
	"github.com/banbox/banbot/config"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// testExchange is the exchange session built from the loaded configuration by
// the integration bootstrap helpers (initApp, initSeriesRepoTestApp). Tests
// pass it explicitly; there is no process-wide default exchange.
var testExchange banexg.BanExchange

// setupTestExchange builds testExchange from the loaded configuration: the data venue of its only market.
func setupTestExchange() *errs.Error {
	cfg := integrationConfig()
	markets, err := exgmarket.NewMarkets(cfg, exgmarket.MarketOptions{Env: cfg.Env})
	if err != nil {
		return err
	}
	market, err := markets.Sole("the orm integration tests")
	if err != nil {
		markets.Close()
		return err
	}
	testExchange = market.DataExchange()
	return nil
}

// newTestExchange builds an explicit exchange session for the given venue
// and market type, reusing the venue options of the loaded configuration.
func newTestExchange(name, market string) (banexg.BanExchange, *errs.Error) {
	cfg := *integrationConfig()
	cfg.Markets = config.SingleMarket("test", name, market)
	markets, err := exgmarket.NewMarkets(&cfg, exgmarket.MarketOptions{Env: cfg.Env})
	if err != nil {
		return nil, err
	}
	return markets.Get("test").DataExchange(), nil
}
