package catalog

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestRealDBQuestCompleteCarriedCurrencies(t *testing.T) {
	storage, dataDir := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBCompleteCarriedCurrencies(t, storage, dataDir)
}

func TestRealDBTimescaleCompleteCarriedCurrencies(t *testing.T) {
	storage, dataDir := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescale")
	realDBCompleteCarriedCurrencies(t, storage, dataDir)
}

// Instruments stored the way the exsymbol carry-over stores them (no currencies, no rule facts) get the currencies
// their symbols name, as a new version, on both backends; the rule facts stay empty (facts pending), a symbol
// without a pair stays untouched, and a second call writes nothing.
func realDBCompleteCarriedCurrencies(t *testing.T, st *ormStorage.Storage, dataDir string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	scope := "cc" + ormtest.RealDBRunID()
	rows := []*orm.Instrument{
		{Scope: scope, Symbol: "BTC/USDT", Asset: "crypto", Kind: orm.KindSpot},
		{Scope: scope, Symbol: "BTC/USDT:USDT", Asset: "crypto", Kind: orm.KindPerp},
		{Scope: scope, Symbol: "BTC/USD:BTC", Asset: "crypto", Kind: orm.KindPerp, Inverse: true},
		{Scope: scope, Symbol: "600000", Asset: "crypto", Kind: orm.KindSpot},
	}
	seed := NewCatalogWithStorage(st, NewSIDAllocatorForStorage(st.Identity(), dataDir), scope)
	if err := BindExSymbolRecoveryDir(seed, dataDir); err != nil {
		t.Fatal(err)
	}
	if err := seed.EnsureInstruments(ctx, rows); err != nil {
		t.Fatal(err)
	}
	written, err := CompleteCarriedCurrencies(ctx, st, dataDir, scope)
	if err != nil || written != 3 {
		t.Fatalf("CompleteCarriedCurrencies = %d err=%v, want 3", written, err)
	}
	reader := NewCatalogWithStorage(st, NewSIDAllocatorForStorage(st.Identity(), dataDir), scope)
	q, conn, connErr := reader.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()
	listed, listErr := On(q).ListInstruments(ctx, scope)
	if listErr != nil || len(listed) != len(rows) {
		t.Fatalf("ListInstruments = %d rows err=%v", len(listed), listErr)
	}
	want := map[string][3]string{
		"BTC/USDT": {"BTC", "USDT", ""}, "BTC/USDT:USDT": {"BTC", "USDT", "USDT"}, "BTC/USD:BTC": {"BTC", "USD", "BTC"},
		"600000": {"", "", ""},
	}
	for _, got := range listed {
		w := want[got.Symbol]
		if got.Base != w[0] || got.Quote != w[1] || got.Settle != w[2] {
			t.Fatalf("%s: currencies = %q/%q/%q, want %v", got.Symbol, got.Base, got.Quote, got.Settle, w)
		}
		if got.Tick != 0 || got.Lot != 0 || !got.Factless() {
			t.Fatalf("%s: rule facts must stay empty: %+v", got.Symbol, got)
		}
	}
	if again, err := CompleteCarriedCurrencies(ctx, st, dataDir, scope); err != nil || again != 0 {
		t.Fatalf("second call = %d err=%v, want 0", again, err)
	}
}
