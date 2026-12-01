package biz

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
)

func TestWalletRecordsFundShortage(t *testing.T) {
	const symbol = "SHORT/USDT:USDT"
	mgr := setupLocalCleanupTest(t, true, false)
	if err := mgr.symbols.SetExSymbols([]*orm.ExSymbol{{
		ID: 1, Exchange: "binance", Market: banexg.MarketLinear, Symbol: symbol,
	}}); err != nil {
		t.Fatal(err)
	}
	wallets := mgr.walletsForOrder()
	wallets.runtimeExg = &protectionTimeExchange{}
	wallets.SetWallets(map[string]float64{"USDT": 100})
	mgr.prices.SetBarPriceAt(mgr.clock.TimeMS(), symbol, 10)
	if wallets.FundShortage() != nil {
		t.Fatal("a fresh wallet reports shortages")
	}
	entry := func(id int64, amount float64) *ormo.InOutOrder {
		od := cleanupPendingExit(id, symbol)
		od.Sid, od.Leverage, od.Enter.Amount, od.Enter.Average = 1, 1, amount, 10
		return od
	}
	// 150 of 100 available: above min_open_rate, so the entry is reduced; the next one finds an empty wallet.
	if _, err := wallets.EnterOd(entry(1, 15)); err != nil {
		t.Fatal(err)
	}
	if _, err := wallets.EnterOd(entry(2, 15)); err == nil {
		t.Fatal("entry on an empty wallet was accepted")
	}
	open := entry(3, 10)
	open.Enter.Filled, open.Profit = 10, -1
	mgr.prices.SetBarPriceAt(mgr.clock.TimeMS(), symbol, 9)
	wallets.Get("USDT").Available = 1
	for range 2 {
		if err := wallets.UpdateOds([]*ormo.InOutOrder{open}, "USDT"); err != nil {
			t.Fatal(err)
		}
	}
	got := wallets.FundShortage()
	if got == nil || got.EntryReduced != 1 || got.EntryRejects != 1 || got.MarginTopUpFails != 2 ||
		got.MarginTopUpOrders != 1 || len(got.Events) != 3 {
		t.Fatalf("shortage = %+v", got)
	}
	if got.Events[0].Kind != FundShortEntryReduced || got.Events[0].Required != 150 || got.Events[0].Available != 100 ||
		got.Events[2].Kind != FundShortMarginTopUp || got.Events[2].Order != open.Key() {
		t.Fatalf("events = %+v", got.Events)
	}
}
