package orm

import (
	"testing"

	"github.com/banbox/banbot/internal/testutil"
)

func TestEnsureInstrumentsSharesSIDForOneIdentity(t *testing.T) {
	testutil.RequireIntegration(t)
	if err := initApp(); err != nil {
		t.Fatalf("initApp failed: %v", err)
	}
	items := []*Instrument{
		{Scope: "macro_test", Symbol: "CPI_US"},
		{Scope: "macro_test", Symbol: "CPI_US"},
	}
	if err := integrationSymbols.EnsureInstruments(items); err != nil {
		t.Fatalf("EnsureSymbols failed: %v", err)
	}
	if items[0].ID == 0 || items[1].ID == 0 {
		t.Fatalf("expected non-zero ids, got %+v", items)
	}
	if items[0].ID != items[1].ID {
		t.Fatalf("expected identical sids for one (scope, symbol), got %+v", items)
	}
	got := integrationSymbols.Get("macro_test", "CPI_US")
	if got == nil || got.ID != items[0].ID {
		t.Fatalf("expected cache lookup by scope/symbol to succeed, got %+v", got)
	}
}
