package opt

import (
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

// A USD account funded with coin only is valued in the report replay at the first bar's open.
func TestReportSeedsPricesToValueCoinFunds(t *testing.T) {
	deps := replayReportDepsForTest(&config.Config{BaseCurrency: "USD"})
	ins := &orm.Instrument{ID: 7, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USD", Base: "BTC", Quote: "USD"}
	if err := deps.Symbols.SetInstruments([]*orm.Instrument{ins}); err != nil {
		t.Fatal(err)
	}
	deps.Clock.SetTimeMS(1000)
	wallets := biz.InitFakeWallets(deps.bizRuntimeDeps())
	wallets.SetWallets(map[string]float64{"BTC": 2})
	if got := wallets.TotalLegal(nil, false); got != 0 {
		t.Fatalf("value without a price = %v", got)
	}
	seedOpenPrices(deps, wallets, []*PairStat{{Instrument: ins, KLines: []*banexg.Kline{{Time: 0, Open: 50000, Close: 60000}}}}, 1000)
	if got := wallets.TotalLegal(nil, false); got != 100000 {
		t.Fatalf("value = %v, want 2 x 50000", got)
	}
}
