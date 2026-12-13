package catalog

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	ormStorage "github.com/banbox/banbot/orm/storage"
)

func TestStorageBoundQueriesDoNotFallBackToLegacySymbols(t *testing.T) {
	other := NewCatalog()
	legacy := &orm.Instrument{ID: 7, Scope: "legacy", Kind: orm.KindSpot, Symbol: "LEGACY/USDT", Base: "LEGACY", Quote: "USDT"}
	if err := other.CacheChecked(legacy); err != nil {
		t.Fatal(err)
	}
	explicit := NewCatalogForVenue("runtime")
	bound := &orm.Instrument{ID: 7, Scope: "runtime", Kind: orm.KindSpot, Symbol: "BOUND/USDT", Base: "BOUND", Quote: "USDT"}
	if err := explicit.CacheChecked(bound); err != nil {
		t.Fatal(err)
	}
	q := ormStorage.NewWithStorage(nil, ormStorage.NewStorage(nil, true, "storage:bound"))
	if got := q.SymbolByID(7); got != nil {
		t.Fatalf("storage-bound query fell back to legacy symbol %q", got.Symbol)
	}
	if got := On(q).WithSeriesCatalog(explicit).SymbolByID(7); got == nil || got.ID != bound.ID || got.Symbol != bound.Symbol {
		t.Fatalf("explicit symbol state was not used: got=%+v", got)
	}
}

func TestExplicitSymbolStateConnDoesNotFallBackToLegacyStorage(t *testing.T) {
	state := NewCatalogWithAllocator(NewSIDAllocatorForStorage("explicit:"+t.Name(), t.TempDir()))
	_, _, err := state.Conn(context.Background())
	if err == nil || !strings.Contains(err.Error(), "not bound to storage") {
		t.Fatalf("explicit symbol state connection error = %v, want fail-closed storage error", err)
	}
}
