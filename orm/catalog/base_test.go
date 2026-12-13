package catalog

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"
)

func TestLoadMarketsUsesGenericContractClassificationForSymbolParams(t *testing.T) {
	catalog := NewCatalog()
	catalog.Cache(&orm.Instrument{
		ID: 1, Scope: "adapter", Kind: orm.KindPerp, Symbol: "ABC/USDT:USDT", Base: "ABC", Quote: "USDT", Settle: "USDT",
	})
	exchange := &ormtest.MarketLoadArgsExchange{
		InfoX:    &banexg.ExgInfo{ID: "adapter", MarketType: banexg.MarketLinear},
		Contract: true,
	}
	if _, err := LoadMarkets(catalog, exchange, false, MarketLoad{Config: &config.Config{}, Core: &core.State{}}); err != nil {
		t.Fatal(err)
	}
	if exchange.LoadCalls != 1 || exchange.SymbolLoadCalls != 1 {
		t.Fatalf("market load calls = %d/%d, want standard load plus capability reload", exchange.LoadCalls, exchange.SymbolLoadCalls)
	}
	if len(exchange.Symbols) != 1 || exchange.Symbols[0] != "ABC/USDT:USDT" {
		t.Fatalf("market load symbols = %#v, want cached contract symbol", exchange.Symbols)
	}
}

func TestLoadMarketsDoesNotGuessSymbolScopedCapability(t *testing.T) {
	catalog := NewCatalog()
	catalog.Cache(&orm.Instrument{
		ID: 1, Scope: "adapter", Kind: orm.KindPerp, Symbol: "ABC/USDT:USDT", Base: "ABC", Quote: "USDT", Settle: "USDT",
	})
	exchange := &ormtest.MarketLoadNoSymbolCapabilityExchange{
		InfoX:    &banexg.ExgInfo{ID: "adapter", MarketType: banexg.MarketLinear},
		Contract: true,
	}
	if _, err := LoadMarkets(catalog, exchange, false, MarketLoad{Config: &config.Config{}, Core: &core.State{}}); err != nil {
		t.Fatal(err)
	}
	if exchange.Loads != 1 {
		t.Fatalf("market load calls = %d, want one unscoped load", exchange.Loads)
	}
}

func TestLoadMarketsDoesNotPassSymbolsToPopulatedContractLoader(t *testing.T) {
	catalog := NewCatalog()
	catalog.Cache(&orm.Instrument{
		ID: 1, Scope: "adapter", Kind: orm.KindPerp, Symbol: "ABC/USDT:USDT", Base: "ABC", Quote: "USDT", Settle: "USDT",
	})
	exchange := &ormtest.MarketLoadArgsExchange{
		InfoX:    &banexg.ExgInfo{ID: "adapter", MarketType: banexg.MarketLinear},
		Contract: true,
		Markets:  banexg.MarketMap{"ABC/USDT:USDT": {Symbol: "ABC/USDT:USDT"}},
	}
	if _, err := LoadMarkets(catalog, exchange, false, MarketLoad{Config: &config.Config{}, Core: &core.State{}}); err != nil {
		t.Fatal(err)
	}
	if exchange.LoadCalls != 1 {
		t.Fatalf("market load calls = %d, want one standard load", exchange.LoadCalls)
	}
	if _, ok := exchange.LoadParams[banexg.ParamSymbols]; ok {
		t.Fatalf("populated contract loader unexpectedly received symbol params: %#v", exchange.LoadParams)
	}
}

func TestLoadMarketsDoesNotInjectSymbolParamsForNonContractMarkets(t *testing.T) {
	catalog := NewCatalog()
	catalog.Cache(&orm.Instrument{
		ID: 1, Scope: "adapter", Kind: orm.KindSpot, Symbol: "ABC/USDT", Base: "ABC", Quote: "USDT",
	})
	exchange := &ormtest.MarketLoadArgsExchange{
		InfoX:    &banexg.ExgInfo{ID: "adapter", MarketType: banexg.MarketSpot},
		Contract: false,
	}
	if _, err := LoadMarkets(catalog, exchange, false, MarketLoad{Config: &config.Config{}, Core: &core.State{}}); err != nil {
		t.Fatal(err)
	}
	if _, ok := exchange.LoadParams[banexg.ParamSymbols]; ok {
		t.Fatalf("spot market load unexpectedly received symbol params: %#v", exchange.LoadParams)
	}
}
