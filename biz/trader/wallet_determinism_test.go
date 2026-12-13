package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// The balances of a wallet without a ledger (a real account's view) are summed in currency order, so the
// result does not depend on the map layout.
func TestDeterministicWalletReductionsUseCanonicalOrder(t *testing.T) {
	enableStrictBacktest(t)
	testCfg.BaseCurrency = "USD3"
	testCfg.FxRates = map[string]float64{"USD1/USD3": 1, "USD2/USD3": 1}
	wallets := &account.VenueBalances{Items: map[string]*account.ItemWallet{
		"USD3": {Coin: "USD3", Available: 1e16},
		"USD1": {Coin: "USD1", Available: 1},
		"USD2": {Coin: "USD2", Available: 1},
	}}
	bindWalletForTest(t, wallets, banexg.MarketSpot)
	want := (float64(1) + 1) + 1e16

	for range 32 {
		if got := account.SumWalletMap(map[string]float64{"c": 1e16, "a": 1, "b": 1}); math.Float64bits(got) != math.Float64bits(want) {
			t.Fatalf("sumWalletMap() = %.17g, want %.17g", got, want)
		}
		if got := wallets.AvaLegal(nil); math.Float64bits(got) != math.Float64bits(want) {
			t.Fatalf("AvaLegal() = %.17g, want %.17g", got, want)
		}
		if got := wallets.FiatValue(false); math.Float64bits(got) != math.Float64bits(want) {
			t.Fatalf("FiatValue() = %.17g, want %.17g", got, want)
		}
	}
	if missing := wallets.Unpriced(); len(missing) != 0 {
		t.Fatalf("unpriced currencies: %v", missing)
	}
}

// The open profit of a simulated account is the ledger's valuation of its positions: it is the same bit for
// bit whatever order list (and in whatever order) a caller hands to the wallet.
func TestDeterministicLedgerValuationIgnoresOrderListOrder(t *testing.T) {
	a := ledgerInsForTest(1, "DETA/USDT:USDT", orm.KindPerp)
	b := ledgerInsForTest(2, "DETB/USDT:USDT", orm.KindPerp)
	c := ledgerInsForTest(3, "DETC/USDT:USDT", orm.KindPerp)
	rig := newLedgerRigForTest(t, &config.Config{Leverage: 10, WalletAmounts: map[string]float64{"USDT": 1e9}}, a, b, c)
	orders := []*ormo.InOutOrder{
		rig.Open(t, a, 10, &strat.EnterReq{Tag: "a", Amount: 0.3}),
		rig.Open(t, b, 10, &strat.EnterReq{Tag: "b", Amount: 0.7, Short: true}),
		rig.Open(t, c, 10, &strat.EnterReq{Tag: "c", Amount: 1e6}),
	}
	startMS := rig.deps.Clock.TimeMS()
	for i, bar := range []struct {
		ins   *orm.Instrument
		close float64
	}{{a, 10.1}, {b, 9.9}, {c, 110}} {
		if err := rig.bar(bar.ins, "1h", startMS, 3_600_000, 10, math.Max(10, bar.close), math.Min(10, bar.close), bar.close); err != nil {
			t.Fatalf("bar %d: %v", i, err)
		}
	}
	// 0.3 x 0.1 + 0.7 x 0.1 + 1e6 x 100
	const wantUPol = 0.03 + 0.07 + 1e8
	want := rig.wallets.EquityWithOrders(orders)
	if upol := rig.wallets.UnrealizedPOLLegal(nil); math.Abs(upol-wantUPol) > 1e-6 || math.Abs(want-(1e9+wantUPol)) > 1e-6 {
		t.Fatalf("unrealized = %.10f equity = %.10f, want %.10f and %.10f", upol, want, wantUPol, 1e9+wantUPol)
	}
	wantItem := rig.wallets.Get("USDT").UnrealizedPOL
	if math.Abs(wantItem-wantUPol) > 1e-6 {
		t.Fatalf("USDT unrealized = %.10f, want %.10f", wantItem, wantUPol)
	}
	for i, permutation := range [][]*ormo.InOutOrder{
		{orders[0], orders[1], orders[2]},
		{orders[2], orders[0], orders[1]},
		{orders[1], orders[2], orders[0]},
		{orders[2]},
		nil,
	} {
		for range 8 {
			if got := rig.wallets.EquityWithOrders(permutation); math.Float64bits(got) != math.Float64bits(want) {
				t.Fatalf("permutation %d: equity = %.17g, want %.17g", i, got, want)
			}
			rig.wallets.ItemsVer = 0 // derive the balances again
			if got := rig.wallets.Get("USDT").UnrealizedPOL; math.Float64bits(got) != math.Float64bits(wantItem) {
				t.Fatalf("permutation %d: UnrealizedPOL = %.17g, want %.17g", i, got, wantItem)
			}
		}
	}
}
