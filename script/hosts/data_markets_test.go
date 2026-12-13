package hosts

import (
	"context"
	"testing"

	"github.com/banbox/banbot/data"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg"
)

func marketsRuntime(t *testing.T, venues ...[2]string) *data.RuntimeDeps {
	t.Helper()
	catalog := ormCatalog.NewCatalog()
	if err := catalog.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "alpha", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		{ID: 2, Scope: "alpha", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"},
		{ID: 3, Scope: "beta", Kind: orm.KindPerp, Symbol: "SOL/USDT:USDT", Base: "SOL", Quote: "USDT", Settle: "USDT"},
		{ID: 4, Scope: "gamma", Kind: orm.KindSpot, Symbol: "XRP/USDT", Base: "XRP", Quote: "USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	var exchanges []banexg.BanExchange
	for _, venue := range venues {
		exchanges = append(exchanges, exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: venue[0], MarketType: venue[1]}}))
	}
	markets := exgmarket.MarketsOf(exchanges...)
	catalog.BindMarkets(markets)
	return &data.RuntimeDeps{
		Env: &rtenv.Env{Symbols: catalog, Markets: markets},
	}
}

func symbolIDs(list []script.SymbolInfo) []int32 {
	ids := make([]int32, len(list))
	for i, item := range list {
		ids[i] = item.SID
	}
	return ids
}

func sameIDs(got []int32, want ...int32) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// One market: a request that names nothing is served by that market's data venue and type.
func TestDataReaderDefaultsToTheOnlyMarket(t *testing.T) {
	r := NewDataReader(DataDeps{Runtime: marketsRuntime(t, [2]string{"alpha", banexg.MarketSpot})}, DataOptions{})
	if r.deps.Exchange != "alpha" || r.deps.Market != "alpha_spot" {
		t.Fatalf("defaults = %q/%q, want alpha/alpha_spot", r.deps.Exchange, r.deps.Market)
	}
	list, err := r.Symbols(t.Context(), script.SymbolsReq{})
	if err != nil || !sameIDs(symbolIDs(list), 1, 2) {
		t.Fatalf("symbols = %+v, %v", list, err)
	}
	for _, item := range list {
		if item.Exchange != "alpha" || item.Market != "alpha_spot" {
			t.Fatalf("symbol info = %+v", item)
		}
	}
}

// Several markets: an unnamed request searches the runtime's markets in label order and every result reports
// its own venue and market label.
func TestDataReaderSearchesEveryMarketInLabelOrder(t *testing.T) {
	rt := marketsRuntime(t, [2]string{"beta", banexg.MarketLinear}, [2]string{"alpha", banexg.MarketSpot})
	var got data.SeriesArgs
	r := NewDataReader(DataDeps{Runtime: rt, Series: func(_ context.Context, a data.SeriesArgs) (*data.SeriesResult, error) {
		got = a
		return &data.SeriesResult{Data: bars(0, 2)}, nil
	}}, DataOptions{})
	if r.deps.Exchange != "" || r.deps.Market != "" {
		t.Fatalf("a multi-market reader got a default venue %q/%q", r.deps.Exchange, r.deps.Market)
	}
	list, err := r.Symbols(t.Context(), script.SymbolsReq{})
	if err != nil || !sameIDs(symbolIDs(list), 1, 2, 3) {
		t.Fatalf("symbols = %+v, %v", list, err)
	}
	if list[0].Exchange != "alpha" || list[0].Market != "alpha_spot" ||
		list[2].Exchange != "beta" || list[2].Market != "beta_linear" {
		t.Fatalf("symbol venues = %+v", list)
	}
	// market selects by label only: a banexg market type names no runtime market
	if none, err := r.Symbols(t.Context(), script.SymbolsReq{Market: banexg.MarketLinear}); err != nil || len(none) != 0 {
		t.Fatalf("market type as selector = %+v, %v", none, err)
	}
	for _, market := range []string{"beta_linear"} {
		if one, err := r.Symbols(t.Context(), script.SymbolsReq{Market: market}); err != nil || !sameIDs(symbolIDs(one), 3) || one[0].Exchange != "beta" {
			t.Fatalf("market %s symbols = %+v, %v", market, one, err)
		}
	}
	// what a listing reports can be passed back
	if back, err := r.Symbols(t.Context(), script.SymbolsReq{Exchange: list[2].Exchange, Market: list[2].Market}); err != nil || !sameIDs(symbolIDs(back), 3) {
		t.Fatalf("passed-back listing = %+v, %v", back, err)
	}
	// an explicit venue outside the markets still lists what the catalog holds for it
	if out, err := r.Symbols(t.Context(), script.SymbolsReq{Exchange: "gamma"}); err != nil || !sameIDs(symbolIDs(out), 4) || out[0].Market != "" || out[0].Exchange != "gamma" {
		t.Fatalf("gamma listing = %+v, %v", out, err)
	}
	// a series request without a venue finds the pair in the market that lists it
	if _, err := r.Series(t.Context(), script.SeriesReq{Symbol: "SOL/USDT:USDT", TimeFrame: "1m", AsOfMS: 10 * minute}); err != nil || got.SID != 3 {
		t.Fatalf("series sid = %d, %v; want 3", got.SID, err)
	}
	// an instrument of no market is not found without naming its venue
	if _, err := r.Series(t.Context(), script.SeriesReq{Symbol: "XRP/USDT", TimeFrame: "1m", AsOfMS: 10 * minute}); dataErrKind(err) != "data_missing" {
		t.Fatalf("outside instrument error = %v, want data_missing", err)
	}
	if _, err := r.Series(t.Context(), script.SeriesReq{Exchange: "gamma", Symbol: "XRP/USDT", TimeFrame: "1m", AsOfMS: 10 * minute}); err != nil || got.SID != 4 {
		t.Fatalf("named venue series sid = %d, %v; want 4", got.SID, err)
	}
}
