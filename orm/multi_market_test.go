package orm

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type multiMarketStubExchange struct {
	banexg.BanExchange
	info         *banexg.ExgInfo
	markets      banexg.MarketMap
	archiveCalls int
	fetchCalls   []multiMarketFetchCall
}

type multiMarketFetchCall struct {
	symbol string
	market string
}

func (e *multiMarketStubExchange) Info() *banexg.ExgInfo {
	return e.info
}

// GetExg exposes the market catalog the way a banexg adapter does.
func (e *multiMarketStubExchange) GetExg() *banexg.Exchange {
	return &banexg.Exchange{ExgInfo: e.info, MarketStore: banexg.MarketStore{Markets: e.markets}}
}

// GetMarket mimics banexg.Exchange.GetMarket in contract mode: when MarketType
// is linear, looking up a spot symbol without LookupExchangeMarket rewrites
// BASE/QUOTE to BASE/QUOTE:USDT.
func (e *multiMarketStubExchange) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	if e.info == nil || e.markets == nil {
		return nil, errs.NewMsg(errs.CodeSymbolInvalid, "markets not loaded")
	}
	if mar := e.markets[symbol]; mar != nil {
		if mar.Spot && e.info.MarketType == banexg.MarketLinear {
			if fut := e.markets[symbol+":"+mar.Quote]; fut != nil {
				return fut, nil
			}
		}
		return mar, nil
	}
	return nil, errs.NewMsg(errs.CodeSymbolInvalid, "no market for %s", symbol)
}

func (e *multiMarketStubExchange) FetchOHLCVArchive(_ context.Context, symbol, _ string, _, _ int64) ([]*banexg.Kline, bool, *errs.Error) {
	e.archiveCalls++
	return []*banexg.Kline{{Time: 1704067200000, Close: 99999}}, true, nil
}

func (e *multiMarketStubExchange) FetchOHLCV(symbol, _ string, since int64, _ int, params map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	mkt, _ := params[banexg.ParamMarket].(string)
	e.fetchCalls = append(e.fetchCalls, multiMarketFetchCall{symbol: symbol, market: mkt})
	price := 50100.0
	if mkt == banexg.MarketSpot {
		price = 50000.0
	}
	return []*banexg.Kline{{Time: since, Open: price, High: price, Low: price, Close: price, Volume: 1}}, nil
}

// A catalog is not tied to one market type any more: the spot and the contract instrument of one venue live
// side by side (the old single-market state rejected the auxiliary market).
func TestCatalogHoldsSpotAndContractOfOneVenue(t *testing.T) {
	state := NewCatalogForVenue("binance")
	if err := state.CacheChecked(&Instrument{
		ID: 1, Scope: "binance", Kind: KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT",
	}); err != nil {
		t.Fatalf("cache linear symbol failed: %v", err)
	}
	if err := state.CacheChecked(&Instrument{
		ID: 2, Scope: "binance", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
	}); err != nil {
		t.Fatalf("cache spot symbol failed: %v", err)
	}
	if got, err := state.Resolve("BTC/USDT"); err != nil || got == nil || got.ID != 2 || got.Kind != KindSpot {
		t.Fatalf("Resolve(BTC/USDT) = %+v, %v", got, err)
	}
	if got, err := state.Resolve("BTC/USDT:USDT"); err != nil || got == nil || got.ID != 1 || !got.IsContract() {
		t.Fatalf("Resolve(BTC/USDT:USDT) = %+v, %v", got, err)
	}
	if _, err := state.Resolve("ETH/USDT"); err == nil {
		t.Fatal("expected uncached symbol lookup to fail")
	}
	// a sid cannot be cached for a second identity
	err := state.CacheChecked(&Instrument{ID: 2, Scope: "binance", Kind: KindSpot, Symbol: "ETH/USDT"})
	if err == nil || !strings.Contains(err.Error(), "already cached for instrument") {
		t.Fatalf("expected sid reuse for another identity to fail, got %v", err)
	}
}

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
	exchange := &multiMarketStubExchange{
		info: &banexg.ExgInfo{
			ID:         "binance",
			MarketType: banexg.MarketLinear,
		},
		markets: marMap,
	}

	// the instrument a market describes carries its real kind and currencies, whatever the venue's market type
	list, resErr := resolveEnsureList(NewCatalogForVenue("binance"), exchange.info, marMap, "binance", []string{"BTC/USDT", "BTC/USDT:USDT"}, nil, false, nil)
	if resErr != nil {
		t.Fatalf("resolveEnsureList failed: %v", resErr)
	}
	if list[0].Kind != KindSpot || list[1].Kind != KindPerp || list[0].Inverse || list[1].Inverse {
		t.Fatalf("expected kinds [spot, perp], got [%s, %s]", list[0].Kind, list[1].Kind)
	}
	if list[1].Base != "BTC" || list[1].Quote != "USDT" || list[1].Settle != "USDT" || list[1].Scope != "binance" {
		t.Fatalf("instrument fields were not taken from the market: %+v", list[1])
	}

	multiState := NewCatalogForVenue("binance")
	// other venues and kinds are accepted, and never answer for the default venue
	if err := multiState.CacheChecked(&Instrument{
		ID: 99, Scope: "okx", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
	}); err != nil {
		t.Fatalf("catalog rejected an instrument of another venue: %v", err)
	}
	if err := multiState.CacheChecked(&Instrument{
		ID: 98, Scope: "binance", Kind: KindPerp, Inverse: true, Symbol: "BTC/USD:BTC", Base: "BTC", Quote: "USD", Settle: "BTC",
	}); err != nil {
		t.Fatalf("catalog rejected an inverse contract: %v", err)
	}
	if _, err := multiState.Resolve("BTC/USDT"); err == nil {
		t.Fatal("an instrument of another venue answered for the default venue")
	}
	if got := multiState.ResolveVenue("okx", "BTC/USDT"); got == nil || got.ID != 99 {
		t.Fatalf("ResolveVenue(okx) = %+v", got)
	}

	if err := multiState.SetInstruments([]*Instrument{
		{ID: 10, Scope: "binance", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		{ID: 11, Scope: "binance", Kind: KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
		{ID: 99, Scope: "okx", Kind: KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
	}); err != nil {
		t.Fatalf("SetInstruments with several kinds and venues failed: %v", err)
	}

	gotSpot, sErr := multiState.Resolve("BTC/USDT")
	if sErr != nil || gotSpot == nil || gotSpot.ID != 10 || gotSpot.Kind != KindSpot {
		t.Fatalf("GetExSymbolCur(BTC/USDT) = %+v, err=%v", gotSpot, sErr)
	}
	gotPerp, pErr := multiState.Resolve("BTC/USDT:USDT")
	if pErr != nil || gotPerp == nil || gotPerp.ID != 11 || gotPerp.Kind != KindPerp {
		t.Fatalf("GetExSymbolCur(BTC/USDT:USDT) = %+v, err=%v", gotPerp, pErr)
	}

	byExgSpot, esErr := multiState.ResolveExchange(exchange, "BTC/USDT")
	if esErr != nil || byExgSpot == nil || byExgSpot.ID != 10 || byExgSpot.Kind != KindSpot {
		t.Fatalf("GetExSymbol(exchange, BTC/USDT) = %+v, err=%v", byExgSpot, esErr)
	}
	byExgPerp, epErr := multiState.ResolveExchange(exchange, "BTC/USDT:USDT")
	if epErr != nil || byExgPerp == nil || byExgPerp.ID != 11 || byExgPerp.Kind != KindPerp {
		t.Fatalf("GetExSymbol(exchange, BTC/USDT:USDT) = %+v, err=%v", byExgPerp, epErr)
	}
}

func TestFetchApiOHLCVCrossMarketPassesExplicitMarketAndSkipsPrimaryArchive(t *testing.T) {
	exchange := &multiMarketStubExchange{
		info: &banexg.ExgInfo{ID: "binance", MarketType: banexg.MarketLinear},
	}
	startMS := int64(1704067200000)
	endMS := startMS + 60_000
	options := KlineRuntimeOptions{
		ClockValid: true,
		NowMS:      startMS + 10*24*3600*1000,
	}

	spotOut := make(chan []*banexg.Kline, 4)
	if err := fetchApiOHLCVWithMarketOptions(context.Background(), exchange, "BTC/USDT", banexg.MarketSpot, "1m", startMS, endMS, spotOut, true, options, nil); err != nil {
		t.Fatalf("spot cross-market fetch failed: %v", err)
	}
	close(spotOut)
	var spotBars []*banexg.Kline
	for batch := range spotOut {
		spotBars = append(spotBars, batch...)
	}
	if exchange.archiveCalls != 0 {
		t.Fatalf("cross-market spot fetch invoked primary linear archive %d times", exchange.archiveCalls)
	}
	if len(exchange.fetchCalls) != 1 || exchange.fetchCalls[0].market != banexg.MarketSpot {
		t.Fatalf("expected ParamMarket=spot on FetchOHLCV, got %+v", exchange.fetchCalls)
	}
	if len(spotBars) != 1 || spotBars[0].Close != 50000.0 {
		t.Fatalf("expected spot close 50000.0, got %+v", spotBars)
	}
}
