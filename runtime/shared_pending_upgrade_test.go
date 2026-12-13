package runtime

import (
	"context"
	"database/sql"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	ords "github.com/banbox/banbot/biz/orders"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

func TestSharedPriorCheckpointSeedsAccountPendingProtectionOnRestart(t *testing.T) {
	f := newSharedTriggerFixture(t)
	f.entry(t, &strat.EnterReq{Tag: "prior-protected-lot", Amount: 1, StopLoss: 95})
	f.process.Close()
	db, err := sql.Open("sqlite", f.opts.StorePath)
	if err != nil {
		t.Fatal(err)
	}
	result, err := db.Exec(`DELETE FROM exec_checkpoint WHERE kind='strategy' AND strategy=? AND name=?`, store.PendingBookStrategy, store.PendingBookName)
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	removed, err := result.RowsAffected()
	if err != nil || removed != 1 {
		db.Close()
		t.Fatalf("prior-version fixture must remove only pending book: rows=%d err=%v", removed, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	p := NewProcess()
	t.Cleanup(p.Close)
	rt, err := p.NewRuntime(Options{Mode: core.RunModeBackTest, AccountOwnerKey: &f.key, SharedExecution: f.opts, SharedOrderBridge: f.bridge})
	if err != nil {
		t.Fatal(err)
	}
	f.rt = rt
	rt.Clock.SetTimeMS(101)
	if err := rt.SharedExecution().Reconcile("prior-checkpoint-restart", 101); err != nil {
		t.Fatal(err)
	}
	before := f.adapter.Metrics().Fills
	ords.InitBridgeOrderMgr(rt.BizDeps(), nil)
	manager := biz.GetOdMgr(rt.Trading, "default").(*ords.SharedOrderMgr)
	f.job = &strat.StratJob{Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "legacy",
		},
	}, Ins: &orm.Instrument{ID: 1, Symbol: "BTC"}, TimeFrame: "ws", Account: "default", CloseLong: true, CloseShort: true, ExgStopLoss: true, ExgTakeProfit: true}
	engine.Of(f.job).BindRuntimeState(rt.Strategies, rt.Core, rt.Clock)
	engine.Of(f.job).BindRuntimeMarket(rt.Market.Prices, rt.Clock)
	if err := manager.BindJobs([]*strat.StratJob{f.job}); err != nil {
		t.Fatal(err)
	}
	if err := rt.SharedExecution().WithState(func(account *account.SharedAccount) error {
		book, err := account.Store().LoadPendingBook(context.Background())
		if err == nil && len(book) != 1 {
			t.Fatalf("prior protected lot was not seeded: %+v", book)
		}
		if err == nil {
			found := false
			for _, spec := range book[0].Specs {
				found = found || spec.Kind == ledger.StopLossProtection && spec.Level.Equal(dnum.NewFromInt(95))
			}
			if !found {
				t.Fatalf("seeded pending book lost stop protection: %+v", book[0].Specs)
			}
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	orders := engine.Of(f.job).ExecutionSnapshot().LongOrders
	if len(orders) != 1 || orders[0].Enter.Filled != 1 || f.adapter.Metrics().Fills != before {
		t.Fatalf("upgrade must restore without sending: orders=%+v fills=%+v", orders, f.adapter.Metrics())
	}
	open, lock := rt.BizDeps().Orders.GetOpenODs("default")
	lock.Lock()
	restored := open[orders[0].ID]
	lock.Unlock()
	if restored == nil {
		t.Fatal("restored job order missing from facade order state")
	}
	f.price, f.bar = dnum.NewFromInt(94), 2
	rt.Clock.SetTimeMS(102)
	if err := rt.SharedExecution().AdvancePendingExecution(context.Background(), 102); err != nil {
		t.Fatal(err)
	}
	if err := manager.LastError(); err != nil {
		t.Fatal("account tick facade projection failed", err)
	}
	if f.steps(t) != 0 || restored.Exit == nil || restored.Exit.Filled != 1 || f.adapter.Metrics().Fills != before+1 {
		t.Fatalf("account tick did not execute/project upgraded protection: steps=%d exit=%+v fills=%+v", f.steps(t), restored.Exit, f.adapter.Metrics())
	}
	if len(engine.Of(f.job).ExecutionSnapshot().LongOrders) != 0 {
		t.Fatal("account tick left closed protected lot in strategy projection")
	}
}
