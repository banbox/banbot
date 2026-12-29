package orders

import (
	"math"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// Coin-margined contracts in dry-run, hand calculated. A contract is worth its face value / price of the coin.
//
//	Binance COIN-M BTCUSD: 100 USD a contract, step 1. Stake 10% of 1 BTC at 50000 = 0.1 BTC = 50 contracts.
//	  At 55000 a long made 5000/50000 - 5000/55000 = 0.00909091 BTC, 9.0909% of the 0.1 BTC entry value.
//	OKX BTC-USD swap: 100 USD a contract, step 0.1. Stake 0.0123 BTC at 60000 = 7.38 contracts, 7.3 taken,
//	  worth 730/60000 = 0.01216667 BTC. At 54000 a short made 730/54000 - 730/60000 = 0.00135185 BTC.
func TestInverseContractDryRunFigures(t *testing.T) {
	cases := []struct {
		name, step, price, nav, fraction, mark string
		short                                  bool
		steps                                  int64
		value, profit                          float64
	}{
		{"binance coin-m long", "1", "50000", "1", "0.1", "55000", false, 50, 0.1, 0.00909091},
		{"okx inverse swap short", "0.1", "60000", "0.123", "0.1", "54000", true, 73, 0.01216667, 0.00135185},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := dnum.RequireFromString
			instrument := ledger.Instrument{ID: "BTC", SettlementCurrency: "BTC", Valuation: ledger.ValuationInversePerpetual,
				QuantityStep: d(c.step), ContractSize: d("100"), PriceTick: d("0.1"), MoneyScale: 8}
			bridge := bridgeContext()
			bridge.QuantityStep, bridge.ContractSize, bridge.Valuation = instrument.QuantityStep, instrument.ContractSize, instrument.Valuation
			bridge.ReferencePrice, bridge.StrategyNAV, bridge.StakeNAVFraction = d(c.price), d(c.nav), d(c.fraction)
			steps, err := entrySteps(bridge, &strat.EnterReq{})
			if err != nil || steps != c.steps {
				t.Fatalf("%d steps, want %d (%v)", steps, c.steps, err)
			}
			if got := instrument.Notional(steps, d(c.price)).InexactFloat64(); math.Abs(got-c.value) > 1e-6 {
				t.Fatalf("entry worth %v BTC, want %v", got, c.value)
			}
			cost := instrument.Notional(steps, d(c.price))
			if got := instrument.AveragePrice(steps, cost).InexactFloat64(); math.Abs(got-d(c.price).InexactFloat64()) > 0.05 {
				t.Fatalf("average price %v, want %s", got, c.price)
			}

			m := &TSOrderMgr{marks: map[string]float64{"BTC/USD:BTC": d(c.mark).InexactFloat64()}}
			od := &ormo.InOutOrder{IOrder: &ormo.IOrder{Symbol: "BTC/USD:BTC", Short: c.short, Status: ormo.InOutStatusFullEnter},
				Enter: &ormo.ExOrder{Average: d(c.price).InexactFloat64(), Filled: d(c.step).InexactFloat64() * float64(steps)}}
			od.SetLedger(&ormo.OrderLedger{Currency: instrument.SettlementCurrency, Multiplier: instrument.ContractSize.InexactFloat64(), Inverse: true})
			m.applyProfitsLocked(&HubProjectedLot{LotTotals: LotTotals{Entered: steps}, EntryCost: cost}, od, instrument)
			if math.Abs(od.Profit-c.profit) > 1e-7 || math.Abs(od.ProfitRate-c.profit/c.value) > 1e-4 {
				t.Fatalf("profit %v (rate %v), want %v (rate %v)", od.Profit, od.ProfitRate, c.profit, c.profit/c.value)
			}
		})
	}
}
