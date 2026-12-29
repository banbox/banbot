package portfolio

import (
	"math"
	"testing"

	"github.com/banbox/banbot/biz"
	acct "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banexg"
)

// A banexg balance holds Free+Used=Total, Total being the equity with the open profit already in it: every figure
// of the dashboard and of the account reads it once. Multi-assets mode may report Free above Total.
func TestVenueBalanceCountsOpenProfitOnce(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		asset                         banexg.Asset
		total, cash, free, used, upol float64
	}{
		{"profit", banexg.Asset{Free: 7500, Used: 3000, UPol: 500, Total: 10500}, 10500, 10000, 7500, 3000, 500},
		{"loss", banexg.Asset{Free: 6500, Used: 3000, UPol: -500, Total: 9500}, 9500, 10000, 6500, 3000, -500},
		{"multi-assets", banexg.Asset{Free: 12000, Used: 300, UPol: 100, Total: 10100}, 10100, 10000, 12000, 300, 100},
		{"spot", banexg.Asset{Free: 900, Used: 100, Total: 1000}, 1000, 1000, 900, 100, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wallet := acct.NewVenueBalances("a")
			wallet.Bind(acct.WalletEnv{Contract: true})
			asset := tc.asset
			acct.UpdateWalletByBalances(wallet, &banexg.Balances{Assets: map[string]*banexg.Asset{"USDT": &asset}})
			near := func(name string, got, want float64) {
				t.Helper()
				if math.Abs(got-want) > 1e-9 {
					t.Errorf("%s = %v, want %v", name, got, want)
				}
			}
			near("equity", wallet.TotalLegal(nil, true), tc.total)
			near("cash", wallet.TotalLegal(nil, false), tc.cash)
			near("available", wallet.AvaLegal(nil), tc.free)
			near("open profit", wallet.UnrealizedPOLLegal(nil), tc.upol)
			metrics := wallet.AccountMetrics(nil, true)
			near("metrics equity", metrics.Equity, tc.total)
			near("metrics available", metrics.Available, tc.free)
			near("equity with no orders", wallet.EquityWithOrders(nil), tc.total)
			// orders are marked more often than the report: their profit replaces the reported open profit
			withOrders := tc.cash + 200
			if tc.upol == 0 {
				withOrders = tc.total
			}
			near("equity with orders", wallet.EquityWithOrders([]*ormo.InOutOrder{{IOrder: &ormo.IOrder{Status: ormo.InOutStatusFullEnter, Profit: 200}}}), withOrders)

			h := &Portfolio{Core: &common.Core{Deps: &biz.RuntimeDeps{}}}
			items := h.walletItems(wallet)
			if len(items) != 1 {
				t.Fatalf("items %+v", items)
			}
			near("item total", items[0].Total, tc.total)
			near("item free", items[0].Free, tc.free)
			near("item used", items[0].Used, tc.used)
			near("item upol", items[0].Upol, tc.upol)
			view := h.walletCashView(wallet)
			near("view cash", view.Cash[0].Total, tc.cash)
			near("view free", view.Cash[0].Free, tc.free)

			// an emptied currency overwrites what was shown instead of keeping the old amounts
			acct.UpdateWalletByBalances(wallet, &banexg.Balances{Assets: map[string]*banexg.Asset{"USDT": {}}})
			near("emptied equity", wallet.TotalLegal(nil, true), 0)
			near("emptied available", wallet.AvaLegal(nil), 0)
		})
	}
}
