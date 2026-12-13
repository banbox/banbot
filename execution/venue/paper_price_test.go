package venue

import (
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

func TestPaperExecutionPrice(t *testing.T) {
	i := cashOption("call")
	i.PriceTick = intentPrice("0.1")
	obs := ledger.ExecutionObservation{Price: intentPrice("5.04"), Bid: intentPrice("4.9"), Ask: intentPrice("5.1")}
	order := func(side ledger.OrderSide, reduce bool, o ledger.ExecutionObservation) ledger.OrderIntent {
		return ledger.OrderIntent{Instrument: i, Side: side, ReduceOnly: reduce, Observation: o}
	}
	cases := []struct {
		name  string
		model PaperFillModel
		o     ledger.OrderIntent
		want  string
	}{
		{"midpoint buy rounds up", PaperMidpoint, order(ledger.Buy, false, obs), "5.1"},
		{"midpoint sell rounds down", PaperMidpoint, order(ledger.Sell, false, obs), "5"},
		{"bid ask buy takes ask", PaperBidAsk, order(ledger.Buy, false, obs), "5.1"},
		{"bid ask sell takes bid", PaperBidAsk, order(ledger.Sell, false, obs), "4.9"},
		{"mid entry uses observation without slippage", PaperMidEntryMarketExit, order(ledger.Buy, false, obs), "5.1"},
	}
	for _, c := range cases {
		got, err := paperExecutionPrice(c.model, dnum.Zero, c.o)
		if err != nil || !got.Equal(intentPrice(c.want)) {
			t.Errorf("%s: got %v err %v want %s", c.name, got, err, c.want)
		}
	}
	bad := obs
	bad.Bid = dnum.Zero
	if _, err := paperExecutionPrice(PaperBidAsk, dnum.Zero, order(ledger.Buy, false, bad)); err == nil {
		t.Fatal("bid/ask model needs a valid spread")
	}
}
