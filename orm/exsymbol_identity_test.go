package orm

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/internal/testutil"
)

func TestCatalogGetUsesScopeSymbolIdentity(t *testing.T) {
	catalog := NewCatalog()

	item := &Instrument{ID: 101, Scope: "macro", Symbol: "CPI_US"}
	catalog.Cache(item)

	if got := catalog.Get("macro", "CPI_US"); got == nil || got == item || got.ID != item.ID {
		t.Fatalf("expected (scope, symbol) lookup to return a cached copy, got %+v", got)
	}
	if got := catalog.Get("other", "CPI_US"); got != nil {
		t.Fatalf("another scope must be another identity, got %+v", got)
	}
	if got := catalog.BySID(101); got == nil || got.Asset != "crypto" || got.Kind != KindSpot {
		t.Fatalf("cached instrument was not normalized: %+v", got)
	}
}

func TestEnsureInstrumentsReusesIdentity(t *testing.T) {
	testutil.RequireIntegration(t)
	if err := initApp(); err != nil {
		t.Fatalf("initApp failed: %v", err)
	}
	exchange := fmt.Sprintf("macro_test_%d", time.Now().UnixNano())
	items := []*Instrument{
		{Scope: exchange, Symbol: "CPI_US"},
		{Scope: exchange, Symbol: "CPI_US"},
	}
	if err := integrationSymbols.EnsureInstruments(items); err != nil {
		t.Fatalf("EnsureSymbols failed: %v", err)
	}
	if items[0].ID == 0 || items[1].ID == 0 {
		t.Fatalf("expected non-zero ids after EnsureSymbols: %+v", items)
	}
	if items[0].ID != items[1].ID {
		t.Fatalf("expected same sid for same scope/symbol, got %+v", items)
	}
	if got := integrationSymbols.Get(exchange, "CPI_US"); got == nil || got.ID != items[0].ID {
		t.Fatalf("failed to load symbol back from cache: %+v", got)
	}
}

func TestCanonicalDatabaseIdentityNormalizesLoopbackHosts(t *testing.T) {
	dataDir := t.TempDir()
	urls := []string{
		"postgresql://user:pass@localhost:8812/qdb",
		"postgresql://user:pass@127.0.0.1:8812/qdb",
		"postgresql://user:pass@[::1]:8812/qdb",
	}
	want := "database:<loopback>:8812/qdb|qdbdata:" + absoluteStoragePath(filepath.Join(dataDir, "qdbdata"))
	for _, rawURL := range urls {
		if got := CanonicalDatabaseIdentity(rawURL, dataDir); got != want {
			t.Fatalf("CanonicalDatabaseIdentity(%q) = %q, want %q", rawURL, got, want)
		}
	}
}
