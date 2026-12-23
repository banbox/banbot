package strat

import (
	"math"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
)

type usdBridge struct {
	AccountBridge
}

// 100 USD of face is 100/price coin, converted back to USD at the same price.
func (usdBridge) UnitValue(string, int32, float64, float64) (float64, bool) { return 100, true }

type usdBridgeHost struct{ Host }

func (usdBridgeHost) AccountBridge() AccountBridge { return usdBridge{} }
func (usdBridgeHost) DefaultAccount() string       { return "default" }

// 10 contracts of 100 USD are 1000 USD to a USD account and 0.02 BTC (at 50000) without a conversion; the current
// weight of the rebalancer is compared with the equity, so it must be in the base currency.
func TestInverseOrderNotionalInBaseCurrency(t *testing.T) {
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{}, Info: map[string]any{}}
	od.SetLedger(&ormo.OrderLedger{Currency: "BTC", Multiplier: 100, Inverse: true})
	job := &StratJob{Ins: &orm.Instrument{ID: 1}, rt: &Runtime{Host: usdBridgeHost{}}}
	if got := orderNotional(job, od, 50000, 10, 500000); got != 1000 {
		t.Fatal("converted notional", got)
	}
	if got := orderNotional(&StratJob{}, od, 50000, 10, 500000); math.Abs(got-0.02) > 1e-12 {
		t.Fatal("settlement notional without a bridge", got)
	}
	linear := &ormo.InOutOrder{IOrder: &ormo.IOrder{}, Info: map[string]any{}}
	if got := orderNotional(job, linear, 50000, 10, 500000); got != 500000 {
		t.Fatal("linear value must be the caller's", got)
	}
}
