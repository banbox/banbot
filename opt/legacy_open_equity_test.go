package opt

import (
	"math"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
)

// bt_legacy_open_equity (set by bt_compat: v0.9) values the curve as the wallet balance without unrealized profit
// plus the profit of every open order, as v0.9.x did; closed orders add nothing. A spot account is its wallet value.
func TestLegacyOpenEquityAddsOpenOrderProfit(t *testing.T) {
	for _, tc := range []struct {
		name     string
		contract bool
		want     float64
	}{
		{"contract", true, 1000 + 5 - 0.5},
		{"spot", false, 1000},
	} {
		deps := replayReportDepsForTest(&config.Config{BTCompat: config.BtCompatV09})
		bizDeps := deps.bizRuntimeDeps()
		wallet := biz.InitFakeWallets(bizDeps)
		wallet.Bind(account.WalletEnv{Context: bizDeps.Context(), Symbols: bizDeps.Symbols, Markets: bizDeps.Markets, Contract: tc.contract,
			Core: bizDeps.Core, Clock: bizDeps.Clock, Config: bizDeps.Config, Accounts: bizDeps.Accounts, Storage: bizDeps.Storage})
		wallet.Items = map[string]*account.ItemWallet{"USDT": {Coin: "USDT", Available: 1000}}
		openMap, lock := deps.Orders.GetOpenODs(deps.account())
		lock.Lock()
		for _, od := range []*ormo.InOutOrder{
			{IOrder: &ormo.IOrder{ID: 1, Symbol: "BTC/USDT:USDT", Profit: 5, Status: ormo.InOutStatusFullEnter}},
			{IOrder: &ormo.IOrder{ID: 2, Symbol: "BTC/USDT:USDT", Profit: 7, Status: ormo.InOutStatusFullExit}},
			{IOrder: &ormo.IOrder{ID: 3, Symbol: "ETH/USDT:USDT", Profit: -0.5, Status: ormo.InOutStatusPartEnter}},
		} {
			openMap[od.ID] = od
		}
		lock.Unlock()
		r := NewBTResult()
		r.reportDeps = deps
		if !deps.Config.View().LegacyOpenEquity() || (&config.Config{}).LegacyOpenEquity() {
			t.Fatal("only the bt_compat preset selects the v0.9.x open-order valuation")
		}
		if got := r.legacyOpenEquity(wallet, deps); math.Abs(got-tc.want) > 1e-9 {
			t.Fatalf("%s: equity = %v, want %v", tc.name, got, tc.want)
		}
	}
}
