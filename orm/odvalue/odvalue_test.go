package odvalue

import (
	"math"
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

func near(a, b float64) bool { return math.Abs(a-b) <= 1e-12*math.Max(1, math.Abs(b)) }

// 10 contracts of 100 USD: worth 1000/50000 = 0.02 BTC at 50000. A basis of 0.0225 BTC averages 1000/0.0225 =
// 44444.444...; a long closed at 50000 gains 1000 x (1/44444.44 - 1/50000) = 0.0025 BTC.
func TestInverseOrderValuation(t *testing.T) {
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{}, Info: map[string]any{}}
	od.SetLedger(&ormo.OrderLedger{Currency: "BTC", Multiplier: 100, Inverse: true})
	if got := od.Notional(50000, 10); !near(got, 0.02) {
		t.Fatal("value", got)
	}
	avg := AveragePrice(od, 0.0225, 10)
	if !near(avg, 1000/0.0225) {
		t.Fatal("average", avg)
	}
	if got := od.GrossProfit(avg, 50000, 10); !near(got, 0.0025) {
		t.Fatal("profit", got)
	}
}

func TestLinearAveragePrice(t *testing.T) {
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{}, Info: map[string]any{}}
	if AveragePrice(od, 200, 2) != 100 || AveragePrice(od, 200, 0) != 0 {
		t.Fatal("linear average without terms is value / quantity")
	}
	// lot-quoted: 2 lots of 10 at 3500 are worth 70000
	od.SetLedger(&ormo.OrderLedger{Currency: "CNY", Multiplier: 10})
	if AveragePrice(od, od.Notional(3500, 2), 2) != 3500 {
		t.Fatal("the average of a multiplier contract is a price")
	}
}
