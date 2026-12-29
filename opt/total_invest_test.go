package opt

import (
	"math"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm"
	runtimepkg "github.com/banbox/banbot/runtime"
)

// Coin funds under a USD base currency have no rate when the wallets are built: the investment is valued at the
// price known at the backtest start, and a run that never gets one reports no return instead of an infinite one.
func TestTotalInvestValuedAtStartPrice(t *testing.T) {
	process := runtimepkg.NewProcess()
	defer process.Close()
	rt, err := process.NewRuntime(runtimepkg.Options{
		ID: "invest", Mode: core.RunModeBackTest, Env: core.RunEnvDryRun, StartAt: 1000,
		Config: &config.Config{Accounts: map[string]*config.AccountConfig{"default": {}},
			WalletAmounts: map[string]float64{"BTC": 2}, BaseCurrency: "USD"},
		Markets: exgmarket.MarketsOf(newBacktestRuntimeExchangeStub("test", "spot")),
	})
	if err != nil {
		t.Fatal(err)
	}
	symbol := &orm.Instrument{ID: 1, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USD", Base: "BTC", Quote: "USD"}
	rt.Symbols.Cache(symbol)
	lite, liteErr := NewBackTestLite(rt.BizDeps(), ModeTrial, nil, nil, nil)
	if liteErr != nil {
		t.Fatal(liteErr)
	}
	lite.priceInvest()
	if lite.TotalInvest != 0 {
		t.Fatalf("invest without a price = %v", lite.TotalInvest)
	}
	rt.Market.Prices.SetBarPriceAt(rt.Clock.TimeMS(), symbol, 50000)
	rt.Trading.Wallet("default").Ledger().ObserveFXSource() // as the bar feed does
	lite.priceInvest()
	rt.Market.Prices.SetBarPriceAt(rt.Clock.TimeMS(), symbol, 60000)
	rt.Trading.Wallet("default").Ledger().ObserveFXSource()
	lite.priceInvest() // valued once, at the start
	if lite.TotalInvest != 100000 {
		t.Fatalf("invest = %v, want 100000", lite.TotalInvest)
	}
	// the final balance follows the coin's rate: that is no accounting gap
	lite.FinBalance, lite.TotProfit = 120000, 0
	if diff := lite.calcDiff(); diff != 0 {
		t.Fatalf("calcDiff = %v", diff)
	}
}

func TestReturnWithoutInvestmentIsNotInfinite(t *testing.T) {
	r := NewBTResult()
	r.OrderNum, r.TotProfit, r.FinBalance = 2, 33, 47000
	r.setReturnPct()
	for name, v := range map[string]float64{"totProfitPct": r.TotProfitPct, "calcDiff": r.calcDiff()} {
		if math.IsInf(v, 0) || math.IsNaN(v) {
			t.Fatalf("%s = %v", name, v)
		}
	}
	if r.ReturnUnavailable == "" {
		t.Fatal("no reason for the missing return")
	}
	table := r.summary(nil).Table()
	if strings.Contains(table, "Inf") || strings.Contains(table, "NaN") || !strings.Contains(table, "n/a") {
		t.Fatalf("table: %s", table)
	}
}
