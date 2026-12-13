package biz

import (
	"testing"

	"github.com/banbox/banbot/biz/account"
	dashboardpkg "github.com/banbox/banbot/biz/dashboard"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

func TestDashboardChangesWithoutSubscribers(t *testing.T) {
	runtime := NewTradingState()
	_, unsubscribe := runtime.SubscribeDashboardChanges("acc", true, true)
	unsubscribe()
	unsubscribe()
	if got := runtime.dashboard.Count.Load(); got != 0 {
		t.Fatalf("dashboard streams after unsubscribe = %d", got)
	}
	order := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 9}}
	if allocs := testing.AllocsPerRun(100, func() {
		runtime.DashboardStreamFor("acc").Order(order, strat.OdChgEnter, "", false)
	}); allocs != 0 {
		t.Fatalf("allocations per inactive notification = %v", allocs)
	}
}

func TestDashboardChangesIsolationDeduplicationAndOverflow(t *testing.T) {
	runtime, otherRuntime := NewTradingState(), NewTradingState()
	orders, stop := runtime.SubscribeDashboardChanges("acc", true, false)
	defer stop()
	balance, stopBalance := runtime.SubscribeDashboardChanges("acc", false, true)
	defer stopBalance()
	otherAccount, stopOther := runtime.SubscribeDashboardChanges("other", true, true)
	defer stopOther()
	other, stopOtherRuntime := otherRuntime.SubscribeDashboardChanges("acc", true, true)
	defer stopOtherRuntime()

	stream := runtime.DashboardStreamFor("acc")
	order := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 9}}
	stream.Order(order, strat.OdChgEnter, "accepted", false)
	stream.Order(order, strat.OdChgEnter, "accepted", false)
	stream.Order(order, strat.OdChgEnterFill, "filled", true)
	for _, kind := range []int{strat.OdChgEnter, strat.OdChgEnterFill} {
		select {
		case change := <-orders:
			if change.OrderID != 9 || change.Kind != kind {
				t.Fatal(change)
			}
		default:
			t.Fatal("order change missing")
		}
	}
	select {
	case got := <-balance:
		if !got.Balance || got.Kind != strat.OdChgEnterFill {
			t.Fatal(got)
		}
	default:
		t.Fatal("balance change missing")
	}
	for _, updates := range []<-chan dashboardpkg.Change{orders, balance, otherAccount, other} {
		select {
		case got := <-updates:
			t.Fatal("unexpected change", got)
		default:
		}
	}
	for i := 0; i <= cap(orders); i++ {
		stream.Order(order, strat.OdChgExit, "", false)
	}
	for i := 0; i < cap(orders); i++ {
		if _, open := <-orders; !open {
			t.Fatal("buffer closed before remaining events could be read")
		}
	}
	if _, open := <-orders; open {
		t.Fatal("overflowed subscription stayed open")
	}
	stream.Publish(dashboardpkg.Change{Balance: true}, "")
	if got := <-balance; !got.Balance {
		t.Fatal(got)
	}
}

func TestDashboardWalletPublishesOnlyChangedBalances(t *testing.T) {
	trading := NewTradingState()
	wallet := InitFakeWallets(&RuntimeDeps{
		Env:     &rtenv.Env{Core: &core.State{}},
		Trading: trading, DefaultAccount: "acc"})
	events, stop := trading.SubscribeDashboardChanges("acc", false, true)
	defer stop()
	for _, asset := range []banexg.Asset{
		{Total: 100, Free: 100},
		{Total: 100, Free: 100},
		{Total: 100, Free: 90, Used: 10},
		{Total: 100, Free: 90, Used: 10},
		{Total: 100, Free: 100},
	} {
		account.UpdateWalletByBalancesWithRuntime(wallet, &banexg.Balances{Assets: map[string]*banexg.Asset{"USD": &asset}})
	}
	if got := len(events); got != 3 {
		t.Fatalf("balance notifications = %d, want 3", got)
	}
}
