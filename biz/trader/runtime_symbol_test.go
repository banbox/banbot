package trader

import (
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
)

// The simulated account resolves instruments through the catalog its runtime bound, by sid: the ledger
// registration carries that catalog's instrument and its rule set, and an unknown sid is an error.
func TestRuntimeWalletUsesExplicitSymbolState(t *testing.T) {
	symbols := ormCatalog.NewCatalogForVenue("runtime-exchange")
	expected := ledgerInsForTest(77, "SQD/USDT:USDT", orm.KindPerp)
	expected.Scope = "runtime-exchange"
	if err := symbols.CacheChecked(expected); err != nil {
		t.Fatal(err)
	}

	wallets := account.NewVenueBalances("default")
	biz.BindWalletOf(wallets, &biz.RuntimeDeps{
		Env: &rtenv.Env{Symbols: symbols, Config: config.NewSpec(&config.Config{BaseCurrency: "USDT"})},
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
	if got.Ins != symbols.BySID(expected.ID) || got.Ins.Symbol != expected.Symbol || got.Sid != expected.ID || got.Settle != "USDT" || got.Step != 0.0001 || got.Cash {
		t.Fatalf("ledger instrument = %+v, want the catalog's %s as a margined USDT instrument", got, expected.Symbol)
	}
	if ledger.Lookup(expected.ID) != got {
		t.Fatal("ledger registration is not stable")
	}
	if _, err := ledger.Instrument(78); err == nil {
		t.Fatal("a sid outside the runtime catalog was registered")
	}
}
