package catalog_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
)

func TestCatalogGetUsesScopeSymbolIdentity(t *testing.T) {
	catalog := catalog.NewCatalog()

	item := &orm.Instrument{ID: 101, Scope: "macro", Symbol: "CPI_US"}
	catalog.Cache(item)

	if got := catalog.Get("macro", "CPI_US"); got == nil || got == item || got.ID != item.ID {
		t.Fatalf("expected (scope, symbol) lookup to return a cached copy, got %+v", got)
	}
	if got := catalog.Get("other", "CPI_US"); got != nil {
		t.Fatalf("another scope must be another identity, got %+v", got)
	}
	if got := catalog.BySID(101); got == nil || got.Asset != "crypto" || got.Kind != orm.KindSpot {
		t.Fatalf("cached instrument was not normalized: %+v", got)
	}
}

func TestEnsureInstrumentsReusesIdentity(t *testing.T) {
	testutil.RequireIntegration(t)
	if err := catalogtest.InitApp(); err != nil {
		t.Fatalf("initApp failed: %v", err)
	}
	exchange := fmt.Sprintf("macro_test_%d", time.Now().UnixNano())
	items := []*orm.Instrument{
		{Scope: exchange, Symbol: "CPI_US"},
		{Scope: exchange, Symbol: "CPI_US"},
	}
	if err := catalogtest.IntegrationSymbols.EnsureInstruments(context.Background(), items); err != nil {
		t.Fatalf("EnsureSymbols failed: %v", err)
	}
	if items[0].ID == 0 || items[1].ID == 0 {
		t.Fatalf("expected non-zero ids after EnsureSymbols: %+v", items)
	}
	if items[0].ID != items[1].ID {
		t.Fatalf("expected same sid for same scope/symbol, got %+v", items)
	}
	if got := catalogtest.IntegrationSymbols.Get(exchange, "CPI_US"); got == nil || got.ID != items[0].ID {
		t.Fatalf("failed to load symbol back from cache: %+v", got)
	}
}
