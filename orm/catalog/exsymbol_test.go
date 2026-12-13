package catalog_test

import (
	"sort"
	"testing"

	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

func getExchange(name string, market string, t *testing.T) banexg.BanExchange {
	exchange, err := storagetest.NewTestExchange(name, market)
	if err != nil {
		t.Error(err)
		return nil
	}
	markets, err := catalog.LoadMarkets(catalogtest.IntegrationSymbols, exchange, false, catalogtest.IntegrationMarketLoad())
	if err != nil {
		// this test fetches the live exchange market list: an unreachable or geo-blocked venue is no code failure
		t.Skipf("exchange %s/%s markets are not reachable from this host: %v", name, market, err)
		return nil
	}
	log.Info("load exchange markets", zap.String("name", name), zap.String("mak", market),
		zap.Int("num", len(markets)))
	err = catalogtest.LoadIntegrationSymbols()
	if err != nil {
		t.Error(err)
		return nil
	}
	return exchange
}

func TestGetExSymbol(t *testing.T) {
	testutil.RequireIntegration(t)
	err := catalogtest.InitApp()
	if err != nil {
		panic(err)
	}
	bnb := getExchange("binance", "linear", t)
	if bnb == nil {
		return
	}
	marketSymbols := bnb.GetCurMarkets()
	if len(marketSymbols) == 0 {
		t.Fatal("expected binance linear markets to be loaded")
	}
	keys := make([]string, 0, len(marketSymbols))
	for symbol := range marketSymbols {
		keys = append(keys, symbol)
	}
	sort.Strings(keys)
	var pick string
	for _, symbol := range keys {
		if exs := catalogtest.IntegrationSymbols.Get("binance", symbol); exs != nil {
			pick = symbol
			break
		}
	}
	if pick == "" {
		t.Fatal("expected at least one cached binance linear ExSymbol")
	}

	got, err := catalogtest.IntegrationSymbols.ResolveExchange(bnb, pick)
	if err != nil {
		t.Fatalf("integrationSymbols.GetExSymbol(%q) returned error: %v", pick, err)
	}
	if got == nil {
		t.Fatalf("integrationSymbols.GetExSymbol(%q) returned nil", pick)
	}
	if got.Scope != "binance" {
		t.Fatalf("expected exchange binance, got %q", got.Scope)
	}
	if got.Kind != orm.KindPerp || got.Inverse {
		t.Fatalf("expected a linear perp, got kind %q inverse %v", got.Kind, got.Inverse)
	}
	if got.Symbol != pick {
		t.Fatalf("expected symbol %q, got %q", pick, got.Symbol)
	}
	if got.ID == 0 {
		t.Fatalf("expected persisted sid for %q, got 0", pick)
	}
}
