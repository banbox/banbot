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
	if got := Value(od, 50000, 10, 500000); !near(got, 0.02) {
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

func TestLinearOrderValueUnchanged(t *testing.T) {
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{}, Info: map[string]any{}}
	if Value(od, 100, 2, 200.5) != 200.5 || AveragePrice(od, 200, 2) != 100 || AveragePrice(od, 200, 0) != 0 {
		t.Fatal("linear values must be the caller's")
	}
}
