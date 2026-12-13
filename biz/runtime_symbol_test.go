package biz

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
)

// The simulated account resolves instruments through the catalog its runtime bound, by sid: the ledger
// registration carries that catalog's instrument and its rule set, and an unknown sid is an error.
func TestRuntimeWalletUsesExplicitSymbolState(t *testing.T) {
	symbols := catalog.NewCatalogForVenue("runtime-exchange")
	expected := ledgerInsForTest(77, "SQD/USDT:USDT", orm.KindPerp)
	expected.Scope = "runtime-exchange"
	if err := symbols.CacheChecked(expected); err != nil {
		t.Fatal(err)
	}

	wallets := newVenueBalances("default")
	wallets.bindRuntimeDeps(&RuntimeDeps{
		Env: &rtenv.Env{Symbols: symbols, Config: config.NewSnapshot(&config.Config{BaseCurrency: "USDT"})},
	})
	wallets.SetWallets(map[string]float64{"USDT": 100})
	ledger := wallets.Ledger()
	if ledger == nil {
		t.Fatal("simulated wallet has no ledger")
	}
	got, err := ledger.Instrument(expected.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.ins != symbols.BySID(expected.ID) || got.ins.Symbol != expected.Symbol || got.sid != expected.ID || got.settle != "USDT" || got.step != 0.0001 || got.cash {
		t.Fatalf("ledger instrument = %+v, want the catalog's %s as a margined USDT instrument", got, expected.Symbol)
	}
	if ledger.Lookup(expected.ID) != got {
		t.Fatal("ledger registration is not stable")
	}
	if _, err := ledger.Instrument(78); err == nil {
		t.Fatal("a sid outside the runtime catalog was registered")
	}
}
