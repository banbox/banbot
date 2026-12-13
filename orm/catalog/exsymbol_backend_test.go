package catalog_test

import (
	"context"
	"testing"

	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
)

func TestEnsureInstrumentsSharesSIDForOneIdentity(t *testing.T) {
	testutil.RequireIntegration(t)
	if err := catalogtest.InitApp(); err != nil {
		t.Fatalf("initApp failed: %v", err)
	}
	items := []*orm.Instrument{
		{Scope: "macro_test", Symbol: "CPI_US"},
		{Scope: "macro_test", Symbol: "CPI_US"},
	}
	if err := catalogtest.IntegrationSymbols.EnsureInstruments(context.Background(), items); err != nil {
		t.Fatalf("EnsureSymbols failed: %v", err)
	}
	if items[0].ID == 0 || items[1].ID == 0 {
		t.Fatalf("expected non-zero ids, got %+v", items)
	}
	if items[0].ID != items[1].ID {
		t.Fatalf("expected identical sids for one (scope, symbol), got %+v", items)
	}
	got := catalogtest.IntegrationSymbols.Get("macro_test", "CPI_US")
	if got == nil || got.ID != items[0].ID {
		t.Fatalf("expected cache lookup by scope/symbol to succeed, got %+v", got)
	}
}
