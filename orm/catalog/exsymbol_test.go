package catalog_test

import (
	"context"
	"testing"

	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
)

func TestGetExSymbol(t *testing.T) {
	testutil.RequireIntegration(t)
	err := catalogtest.InitApp()
	if err != nil {
		panic(err)
	}
	// a recorded market of the venue, under a symbol no real data uses
	const pick = "GETEXS/USDT:USDT"
	bnb := ormtest.NewFakeVenue("binance", ormtest.CryptoPerpMarket(pick, "GETEXS", "USDT"))
	if _, err = catalogtest.IntegrationSymbols.SyncVenue(context.Background(), bnb, catalog.SyncOptions{}); err != nil {
		t.Fatal(err)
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
