package biz

import (
	"math"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
)

// A split that consumes every entry fill must leave nothing to mark or settle, including when Amount and Filled
// differ by a floating point remainder.
func TestNoProfitFromUnfilledOrderRemainder(t *testing.T) {
	const symbol = "SPLITDUST/USDT:USDT"
	const initial = 1000.0
	oldReal, oldContract := core.EnvReal, core.IsContract
	core.EnvReal, core.IsContract = false, true
	t.Cleanup(func() { core.EnvReal, core.IsContract = oldReal, oldContract })
	restore, err := orm.InstallFrozenExSymbols([]*orm.ExSymbol{{
		ID: 1, Exchange: "binance", Market: banexg.MarketLinear, Symbol: symbol,
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restore)

	filled := 10.0
	order := &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: 1, Sid: 1, Symbol: symbol, Strategy: "test",
			EnterAt: 1, Status: ormo.InOutStatusFullEnter, Leverage: 1},
		Enter: &ormo.ExOrder{Average: 100, Amount: math.Nextafter(filled, math.Inf(1)), Filled: filled,
			Status: ormo.OdStatusClosed},
	}
	wallet := &ItemWallet{
		Coin: "USDT", Available: initial,
		Pendings: map[string]float64{}, Frozens: map[string]float64{},
	}
	wallets := &BanWallets{Items: map[string]*ItemWallet{"USDT": wallet}}
	order.UpdateProfits(90)
	part := order.CutPart(filled, 0)
	if order.Enter.Filled != 0 || part.Enter.Filled != filled {
		t.Fatalf("unexpected quantities in split: parent=%g part=%g", order.Enter.Filled, part.Enter.Filled)
	}
	equity := wallets.EquityWithOrders([]*ormo.InOutOrder{order})
	order.Exit = &ormo.ExOrder{Average: 90}
	order.Status = ormo.InOutStatusFullExit
	order.UpdateProfits(90)
	wallets.ConfirmOdExit(order, 90)
	if equity != initial || wallet.Available != initial {
		t.Fatalf("zero-fill remainder changed account: marked %.2f, settled %.2f, expected %.2f",
			equity, wallet.Available, initial)
	}
}
