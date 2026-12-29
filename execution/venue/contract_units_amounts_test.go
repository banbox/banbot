package venue

import (
	"context"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// The amount handed to banexg is base units for every venue contract size, on entries, partial and full closes
// and resting exits (stop and take-profit legs), with money floored to whole venue contracts. Here the step and
// minimum are one venue contract, as banexg reports them.
func TestSentAmountsAreBaseUnitsForEveryContractSize(t *testing.T) {
	for _, c := range []struct {
		name        string
		size, price string
		amount      float64 // base units 400 USDT buys, floored to whole contracts
	}{
		{"BTC 0.01", "0.01", "30000", 0.01},
		{"BTC 0.0001", "0.0001", "30000", 0.0133},
		{"ETH 0.1", "0.1", "1500", 0.2},
		{"unit 1", "1", "7", 57},
		{"DOGE 1000", "1000", "0.05", 8000},
		{"SHIB 1000000", "1000000", "0.000004", 100000000},
	} {
		t.Run(c.name, func(t *testing.T) {
			size, price := intentPrice(c.size), intentPrice(c.price)
			market := swapMarket(size.InexactFloat64(), size.InexactFloat64())
			market.Precision.Price = 0.000000001
			instrument := swapInstrument(t, market)
			steps, err := instrument.StepsForValue(intentPrice("400"), price)
			if err != nil {
				t.Fatal(err)
			}
			// one contract of money buys one step, a hair less buys nothing
			one := instrument.Notional(1, price)
			if got, _ := instrument.StepsForValue(one, price); got != 1 {
				t.Fatalf("money of one contract %s = %d steps", one, got)
			}
			if got, _ := instrument.StepsForValue(one.Sub(dnum.New(1, -12)), price); got != 0 {
				t.Fatalf("money below one contract = %d steps", got)
			}
			if instrument.MinSteps != 1 {
				t.Fatal("venue minimum of one contract", instrument.MinSteps)
			}

			_, _, exchange, _, config := banexgFixture(t)
			config.Instruments = []BanexgInstrument{{Symbol: "BTC/USDT:USDT", Instrument: instrument}}
			adapter, err := NewBanexgAdapter(context.Background(), exchange, config)
			if err != nil {
				t.Fatal(err)
			}
			sent := 0.0
			exchange.create = func(_, _, _ string, amount, _ float64, _ map[string]any) (*banexg.Order, *errs.Error) {
				sent = amount
				return &banexg.Order{ID: "v", Status: banexg.OdStatusOpen}, nil
			}
			half := steps / 2
			for _, order := range []struct {
				name   string
				side   ledger.OrderSide
				steps  int64
				reduce bool
				limit  dnum.Dec
			}{
				{"entry", ledger.Buy, steps, false, dnum.Zero},
				{"close", ledger.Sell, steps, true, dnum.Zero},
				{"partial close", ledger.Sell, max(half, 1), true, dnum.Zero},
				{"take profit leg", ledger.Sell, max(half, 1), true, price},
				{"last contract", ledger.Sell, 1, true, price},
			} {
				intent := ledger.OrderIntent{ID: "x", Instrument: instrument, Side: order.side, Steps: order.steps, ReduceOnly: order.reduce,
					Limit: order.limit, Observation: ledger.ExecutionObservation{Price: price, AtMS: 10}, SubmitAtMS: 11}
				sent = 0
				_, _ = adapter.Submit(context.Background(), intent, "c1")
				want := dnum.NewFromInt(order.steps).Mul(size).InexactFloat64()
				if sent != want || order.name == "entry" && sent != c.amount {
					t.Fatalf("%s: sent %v, want %v (entry %v)", order.name, sent, want, c.amount)
				}
			}
		})
	}
}
