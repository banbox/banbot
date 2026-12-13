package storagetest

import (
	"github.com/banbox/banbot/config"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// setupTestExchange builds testExchange from the loaded configuration: the data venue of its only market.
func SetupTestExchange() *errs.Error {
	cfg := IntegrationConfig()
	markets, err := exgmarket.NewMarkets(cfg, exgmarket.MarketOptions{Env: cfg.Env})
	if err != nil {
		return err
	}
	market, err := markets.Sole("the orm integration tests")
	if err != nil {
		markets.Close()
		return err
	}
	ormtest.TestExchange = market.DataExchange()
	return nil
}

// newTestExchange builds an explicit exchange session for the given venue
// and market type, reusing the venue options of the loaded configuration.
func NewTestExchange(name, market string) (banexg.BanExchange, *errs.Error) {
	cfg := *IntegrationConfig()
	cfg.Markets = config.SingleMarket("test", name, market)
	markets, err := exgmarket.NewMarkets(&cfg, exgmarket.MarketOptions{Env: cfg.Env})
	if err != nil {
		return nil, err
	}
	return markets.Get("test").DataExchange(), nil
}
