package catalog_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
)

func TestEnsureSymbolsStoresCanonicalExSymbol(t *testing.T) {
	testutil.RequireIntegration(t)
	err := catalogtest.InitApp()
	if err != nil {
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
		t.Fatalf("expected non-zero ids: %+v", items)
	}
	if items[0].ID != items[1].ID {
		t.Fatalf("expected identical ids for same logical source: %+v", items)
	}

	if got := catalogtest.IntegrationSymbols.Get(exchange, "CPI_US"); got == nil || got.ID != items[0].ID {
		t.Fatalf("lookup mismatch: %+v", got)
	}
}
