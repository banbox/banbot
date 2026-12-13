package trader

import (
	"math"
	"slices"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
)

func TestLegacyItemWalletUsedIsStableAcrossMapLayouts(t *testing.T) {
	enableLegacyWalletReplay(t)

	want := (float64(1) + 1) + 1e16
	entries := []struct {
		key string
		val float64
	}{{"a", 1}, {"b", 1}, {"c", 1e16}}
	for _, target := range []string{"pendings", "frozens"} {
		for shift := range entries {
			values := make(map[string]float64, len(entries))
			for offset := range entries {
				entry := entries[(shift+offset)%len(entries)]
				values[entry.key] = entry.val
			}
			wallet := &account.ItemWallet{Pendings: map[string]float64{}, Frozens: map[string]float64{}}
			if target == "pendings" {
				wallet.Pendings = values
			} else {
				wallet.Frozens = values
			}
			for range 32 {
				if got := wallet.Used(); math.Float64bits(got) != math.Float64bits(want) {
					t.Fatalf("%s layout %d: Used() = %.17g, want %.17g", target, shift, got, want)
				}
			}
		}
	}
}

// The balances of a wallet without a ledger are converted by the instruments quoting each currency in the base
// currency and summed in currency order: the huge opposite amounts cancel before the small one is added.
func TestLegacyWalletLegalValuesUseStableCoinOrder(t *testing.T) {
	enableLegacyWalletReplay(t)
	testCfg.BaseCurrency = "USDT"
	wallets := &account.VenueBalances{Items: map[string]*account.ItemWallet{
		"DET_A": {Coin: "DET_A", Available: 1e16},
		"DET_B": {Coin: "DET_B", Available: -1e16},
		"DET_C": {Coin: "DET_C", Available: 1},
	}}
	deps := explicitDepsForTest(t, banexg.MarketSpot)
	deps.Symbols = catalog.NewCatalogForVenue("binance")
	for i, coin := range []string{"DET_A", "DET_B", "DET_C"} {
		if err := deps.Symbols.CacheChecked(ledgerInsForTest(int32(i+1), coin+"/USDT", orm.KindSpot)); err != nil {
			t.Fatal(err)
		}
		setBarPriceForTest(deps, coin+"/USDT", 1)
	}
	biz.BindWalletOf(wallets, deps)
	for range 100 {
		if got := wallets.AvaLegal(nil); got != 1 {
			t.Fatalf("legacy wallet total = %v, want 1", got)
		}
	}
	if missing := wallets.Unpriced(); len(missing) != 0 {
		t.Fatalf("unpriced currencies: %v", missing)
	}
}

func enableLegacyWalletReplay(t *testing.T) {
	t.Helper()
	originalData := testCfg
	originalBacktest := testBackTest
	t.Cleanup(func() {
		testCfg = originalData
		testBackTest = originalBacktest
	})
	testBackTest = true
	testCfg.BTLegacyWallet = true
}

// A position of the simulated account is valued at the last price its instrument traded at, however old: a
// back-test mark does not expire (a held position is never dropped from the account value). Without any
// price the value is unavailable and says what is missing; it is never reported as 0 or -1.
func TestLedgerMarkKeepsLastBarPriceAndReportsMissingMark(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		ins := ledgerInsForTest(1, "HELD-VALUATION/USDT", orm.KindSpot)
		// bt_legacy_wallet_price no longer changes the valuation
		rig := newLedgerRigForTest(t, &config.Config{BTLegacyWallet: legacy, WalletAmounts: map[string]float64{"USDT": 1000}}, ins)
		wallets := rig.wallets
		ledger := wallets.Ledger()
		li, err := ledger.Instrument(ins.ID)
		if err != nil {
			t.Fatal(err)
		}
		// a holding the account got without the instrument ever printing a price in this runtime
		if _, err = ledger.FillEntry(li, "seed", true, int64(math.Round(10/li.Step)), 50, 1, false, rig.deps.Clock.TimeMS()); err != nil {
			t.Fatal(err)
		}
		value, err := wallets.Value()
		if err != nil || value.Available || !slices.Equal(value.MissingMarks, []string{li.Id}) {
			t.Fatalf("legacy=%v: value without a mark = %+v (err %v), want unavailable with the missing mark", legacy, value, err)
		}
		if missing := wallets.Unpriced(); !slices.Equal(missing, []string{ins.Symbol}) {
			t.Fatalf("legacy=%v: unpriced = %v, want [%s]", legacy, missing, ins.Symbol)
		}
		if equity, known := wallets.Equity(); known || equity != 1000 {
			t.Fatalf("legacy=%v: equity without a mark = %v (known %v), want the last known 1000 flagged unknown", legacy, equity, known)
		}
		if due, valued := wallets.LiquidationDue(); due || !valued {
			t.Fatalf("legacy=%v: spot account liquidation = %v (valued %v)", legacy, due, valued)
		}

		rig.at(rig.deps.Clock.TimeMS(), ins, 40)
		ledger.Ver++ // prices changed outside the order manager's bar feed
		if got := wallets.TotalLegal(nil, false); got != 1000 {
			t.Fatalf("legacy=%v: total at cost = %v, want 1000", legacy, got)
		}
		if got := wallets.TotalLegal(nil, true); got != 900 {
			t.Fatalf("legacy=%v: total at the mark = %v, want 500 cash + 10 x 40", legacy, got)
		}
		// far beyond the expiry of a quoted price: the holding keeps its last bar price
		rig.deps.Clock.AdvanceMS(marketstate.PriceExpireMS*10 + 1)
		ledger.Ver++
		if got, known := wallets.Equity(); !known || got != 900 {
			t.Fatalf("legacy=%v: stale held position must keep its last bar price: got %v (known %v), want 900", legacy, got, known)
		}
		if missing := wallets.Unpriced(); len(missing) != 0 {
			t.Fatalf("legacy=%v: unpriced after expiry = %v", legacy, missing)
		}
	}
}

// A currency is converted to the base currency by the last bar price of an instrument of the catalog quoting
// the pair, in either direction; a fully paid instrument is preferred over a contract, fixed fx_rates over
// both. A pair nobody quotes is unavailable: no rate is assumed.
func TestLedgerFXFindsPairInstrument(t *testing.T) {
	testCfgOld := testCfg
	t.Cleanup(func() { testCfg = testCfgOld })
	testCfg.BaseCurrency = "USDT"
	testCfg.FxRates = map[string]float64{"EUR/USDT": 1.25}
	deps := explicitDepsForTest(t, banexg.MarketSpot)
	deps.Symbols = catalog.NewCatalogForVenue("binance")
	for i, c := range []struct {
		symbol, kind string
		price        float64
	}{
		{"BNB/USDT", orm.KindSpot, 300}, {"SOL/USDT:USDT", orm.KindPerp, 150},
		{"ETH/USDT:USDT", orm.KindPerp, 2100}, {"ETH/USDT", orm.KindSpot, 2000},
		{"USDT/TRY", orm.KindSpot, 40}, {"IDLE/USDT", orm.KindSpot, 0},
	} {
		if err := deps.Symbols.CacheChecked(ledgerInsForTest(int32(i+1), c.symbol, c.kind)); err != nil {
			t.Fatal(err)
		}
		if c.price > 0 {
			setBarPriceForTest(deps, c.symbol, c.price)
		}
	}
	wallets := account.NewVenueBalances("default")
	biz.BindWalletOf(wallets, deps)
	for coin, want := range map[string]float64{"BNB": 300, "SOL": 150, "ETH": 2000, "TRY": 1.0 / 40, "EUR": 1.25, "USDT": 1} {
		got, ok := wallets.RateOf(coin)
		if !ok || math.Abs(got-want) > 1e-12 {
			t.Fatalf("%s: rate = %v (known %v), want %v", coin, got, ok, want)
		}
	}
	// no instrument, or an instrument that has no price yet
	for _, coin := range []string{"NONE", "IDLE"} {
		if got, ok := wallets.RateOf(coin); ok || got != 0 {
			t.Fatalf("%s: rate = %v (known %v), want unavailable", coin, got, ok)
		}
	}
	// the reverse direction is the reciprocal
	wallets.SetWallets(map[string]float64{"USDT": 600, "BNB": 1})
	if got, ok := wallets.Ledger().Rate("USDT", "BNB"); !ok || math.Abs(got-1.0/300) > 1e-15 {
		t.Fatalf("USDT->BNB = %v (known %v), want 1/300", got, ok)
	}
	if got := wallets.TotalLegal(nil, true); math.Abs(got-900) > 1e-9 {
		t.Fatalf("600 USDT + 1 BNB = %v, want 900", got)
	}
	// an account holding a currency nobody quotes cannot be valued, and says which pair is missing
	wallets.SetWallets(map[string]float64{"USDT": 600, "NONE": 5})
	if value, err := wallets.Value(); err != nil || value.Available || !slices.Equal(wallets.Unpriced(), []string{"NONE/USDT"}) {
		t.Fatalf("value with an unquoted currency = %+v (err %v), unpriced %v", value, err, wallets.Unpriced())
	}
}
