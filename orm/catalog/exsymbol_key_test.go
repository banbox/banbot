package catalog

import (
	"testing"

	"github.com/banbox/banbot/orm"
)

// The first sid cached for a (scope, symbol) owns the identity; a second physical row of the same identity stays
// reachable by sid only (the catalog no longer prefers a row by its ExgReal: the field is gone).
func TestCatalogFirstSIDKeepsIdentity(t *testing.T) {
	catalog := NewCatalog()
	first := &orm.Instrument{ID: 2, Scope: "macro", Symbol: "CPI_US"}
	second := &orm.Instrument{ID: 1, Scope: "macro", Symbol: "CPI_US"}

	if err := catalog.CacheChecked(first); err != nil {
		t.Fatal(err)
	}
	if err := catalog.CacheChecked(second); err != nil {
		t.Fatal(err)
	}
	if got := catalog.Get("macro", "CPI_US"); got == nil || got == first || got.ID != first.ID {
		t.Fatalf("expected the first cached sid to keep the identity, got %+v", got)
	}
	if got := catalog.BySID(1); got == nil || got.Symbol != "CPI_US" {
		t.Fatalf("second physical row must stay reachable by sid, got %+v", got)
	}
	if catalog.SymbolCount() != 1 {
		t.Fatalf("SymbolCount = %d, want one logical identity", catalog.SymbolCount())
	}
}
