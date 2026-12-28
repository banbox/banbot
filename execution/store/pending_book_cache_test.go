package store

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// The pending book is decoded once per payload: callers edit what they load, and a saved change must be read.
func TestPendingBookIsCopiedPerLoadAndRereadOnChange(t *testing.T) {
	ctx := context.Background()
	key := ledger.AccountKey{VenueSessionIdentity: "binance/spot/dry_run", Account: "a", SettlementDomain: "USDT"}
	s, err := OpenStoreWithLeaseDir(filepath.Join(t.TempDir(), "ledger.db"), key, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	one := dnum.NewFromInt(1)
	instrument := ledger.Instrument{ID: "BTC/USDT", Version: "v", Valuation: ledger.ValuationSpot, SettlementCurrency: "USDT", QuantityStep: one, ContractSize: one, PriceTick: one, MoneyScale: 8, MinSteps: 1, MinNotional: one}
	definition := ledger.PendingDefinition{Instrument: instrument, Order: ledger.PendingOrder{Strategy: "s", Lot: "l",
		Entry:       ledger.EligibleIntent{ID: "e", Account: key, Strategy: "s", Lot: "l", Instrument: "BTC/USDT", Kind: ledger.EntryIntent, Side: ledger.Buy, QuantitySteps: 2, State: ledger.PendingCondition},
		Protections: map[string]ledger.EligibleIntent{}, ProtectionDone: map[string]bool{"stop_loss": false}}}
	save := func(d ledger.PendingDefinition) {
		t.Helper()
		point, err := PendingBookCheckpoint([]ledger.PendingDefinition{d})
		if err != nil {
			t.Fatal(err)
		}
		if err = s.SaveStrategyCheckpoint(ctx, point.Strategy, point.Name, point.Payload); err != nil {
			t.Fatal(err)
		}
	}
	load := func() ledger.PendingDefinition {
		t.Helper()
		book, err := s.LoadPendingBook(ctx)
		if err != nil || len(book) != 1 {
			t.Fatal(book, err)
		}
		return book[0]
	}
	save(definition)
	before := s.Version()
	for range 2 {
		got := load()
		if got.Order.ProtectionDone["stop_loss"] || got.Order.Desired != 0 {
			t.Fatal("a caller's edit reached the next load", got.Order)
		}
		got.Order.ProtectionDone["stop_loss"], got.Order.Desired = true, 7
	}
	if s.Version() != before {
		t.Fatal("reading changed the version")
	}
	definition.Order.Desired = 2
	save(definition)
	if got := load(); got.Order.Desired != 2 || s.Version() == before {
		t.Fatal("saved change not read", got.Order.Desired, s.Version(), before)
	}
}
