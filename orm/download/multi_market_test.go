package download

import (
	"context"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
)

func TestCatalogResolvesSpotAndLinearOfSeveralVenuesWithoutContamination(t *testing.T) {
	spotMarket := &banexg.Market{
		ID: "BTCUSDT", Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
		Type: banexg.MarketSpot, Spot: true, Active: true,
	}
	linearMarket := &banexg.Market{
		ID: "BTCUSDT", Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT",
		Type: banexg.MarketLinear, Contract: true, Linear: true, Swap: true, Active: true,
	}
	marMap := banexg.MarketMap{
		spotMarket.Symbol:   spotMarket,
		linearMarket.Symbol: linearMarket,
	}
	exchange := &ormtest.MultiMarketStubExchange{
		InfoX: &banexg.ExgInfo{
			ID:         "binance",
			MarketType: banexg.MarketLinear,
		},
		Markets: marMap,
	}

	// the instrument a market describes carries its real kind and currencies, whatever the venue's market type
	list, resErr := resolveEnsureList(context.Background(), catalog.NewCatalogForVenue("binance"), exchange.InfoX, marMap, "binance", []string{"BTC/USDT", "BTC/USDT:USDT"}, nil, false, nil)
	if resErr != nil {
		t.Fatalf("resolveEnsureList failed: %v", resErr)
	}
	if list[0].Kind != orm.KindSpot || list[1].Kind != orm.KindPerp || list[0].Inverse || list[1].Inverse {
		t.Fatalf("expected kinds [spot, perp], got [%s, %s]", list[0].Kind, list[1].Kind)
	}
	if list[1].Base != "BTC" || list[1].Quote != "USDT" || list[1].Settle != "USDT" || list[1].Scope != "binance" {
		t.Fatalf("instrument fields were not taken from the market: %+v", list[1])
	}

	multiState := catalog.NewCatalogForVenue("binance")
	// other venues and kinds are accepted, and never answer for the default venue
	if err := multiState.CacheChecked(&orm.Instrument{
		ID: 99, Scope: "okx", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
	}); err != nil {
		t.Fatalf("catalog rejected an instrument of another venue: %v", err)
	}
	if err := multiState.CacheChecked(&orm.Instrument{
		ID: 98, Scope: "binance", Kind: orm.KindPerp, Inverse: true, Symbol: "BTC/USD:BTC", Base: "BTC", Quote: "USD", Settle: "BTC",
	}); err != nil {
		t.Fatalf("catalog rejected an inverse contract: %v", err)
	}
	if _, err := multiState.Resolve("BTC/USDT"); err == nil {
		t.Fatal("an instrument of another venue answered for the default venue")
	}
	if got := multiState.ResolveVenue("okx", "BTC/USDT"); got == nil || got.ID != 99 {
		t.Fatalf("ResolveVenue(okx) = %+v", got)
	}

	if err := multiState.SetInstruments([]*orm.Instrument{
		{ID: 10, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		{ID: 11, Scope: "binance", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
		{ID: 99, Scope: "okx", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
	}); err != nil {
		t.Fatalf("SetInstruments with several kinds and venues failed: %v", err)
	}

	gotSpot, sErr := multiState.Resolve("BTC/USDT")
	if sErr != nil || gotSpot == nil || gotSpot.ID != 10 || gotSpot.Kind != orm.KindSpot {
		t.Fatalf("GetExSymbolCur(BTC/USDT) = %+v, err=%v", gotSpot, sErr)
	}
	gotPerp, pErr := multiState.Resolve("BTC/USDT:USDT")
	if pErr != nil || gotPerp == nil || gotPerp.ID != 11 || gotPerp.Kind != orm.KindPerp {
		t.Fatalf("GetExSymbolCur(BTC/USDT:USDT) = %+v, err=%v", gotPerp, pErr)
	}

	byExgSpot, esErr := multiState.ResolveExchange(exchange, "BTC/USDT")
	if esErr != nil || byExgSpot == nil || byExgSpot.ID != 10 || byExgSpot.Kind != orm.KindSpot {
		t.Fatalf("GetExSymbol(exchange, BTC/USDT) = %+v, err=%v", byExgSpot, esErr)
	}
	byExgPerp, epErr := multiState.ResolveExchange(exchange, "BTC/USDT:USDT")
	if epErr != nil || byExgPerp == nil || byExgPerp.ID != 11 || byExgPerp.Kind != orm.KindPerp {
		t.Fatalf("GetExSymbol(exchange, BTC/USDT:USDT) = %+v, err=%v", byExgPerp, epErr)
	}
}

func TestFetchApiOHLCVCrossMarketPassesExplicitMarketAndSkipsPrimaryArchive(t *testing.T) {
	exchange := &ormtest.MultiMarketStubExchange{
		InfoX: &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear},
	}
	startMS := int64(1704067200000)
	endMS := startMS + 60_000
	options := storage.KlineRuntimeOptions{
		ClockValid: true,
		NowMS:      startMS + 10*24*3600*1000,
	}

	spotOut := make(chan []*banexg.Kline, 4)
	if err := fetchApiOHLCVWithMarketOptions(context.Background(), exchange, "BTC/USDT", banexg.MarketSpot, "1m", startMS, endMS, spotOut, true, options, nil, nil, nil); err != nil {
		t.Fatalf("spot cross-market fetch failed: %v", err)
	}
	close(spotOut)
	var spotBars []*banexg.Kline
	for batch := range spotOut {
		spotBars = append(spotBars, batch...)
	}
	if exchange.ArchiveCalls != 0 {
		t.Fatalf("cross-market spot fetch invoked primary linear archive %d times", exchange.ArchiveCalls)
	}
	if len(exchange.FetchCalls) != 1 || exchange.FetchCalls[0].Market != banexg.MarketSpot {
		t.Fatalf("expected ParamMarket=spot on FetchOHLCV, got %+v", exchange.FetchCalls)
	}
	if len(spotBars) != 1 || spotBars[0].Close != 50000.0 {
		t.Fatalf("expected spot close 50000.0, got %+v", spotBars)
	}
}
