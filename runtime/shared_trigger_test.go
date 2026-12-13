package runtime

import (
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/strat/engine"
	"time"

	"context"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/orders"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	faccount "github.com/banbox/banbot/factor/account"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

type sharedTriggerFixture struct {
	process    *Process
	key        ledger.AccountKey
	opts       *exacct.SharedExecutionOptions
	bridge     *biz.SharedOrderBridgeConfig
	rt         *Runtime
	manager    account.IOrderMgr
	job        *strat.StratJob
	adapter    *faccount.PaperAdapter
	price      dnum.Dec
	bar        int64
	cutoverErr error
	// quote overrides the simulated quote; the account keeps the declaration's Quote closure it was built with.
	quote func(string, int64) (ledger.VisibleQuote, error)
}

// shortReportTiming shrinks the 15s report-source join and stream-setup bounds; the hostile-source tests wait them out.
func shortReportTiming() exacct.ExecutionTiming {
	return exacct.ExecutionTiming{ReportJoinTimeout: 2 * time.Second, OperationTimeout: 2 * time.Second}
}

func newSharedTriggerFixture(t *testing.T) *sharedTriggerFixture {
	return newSharedTriggerFixtureWithAdapter(t, nil)
}
func newSharedTriggerFixtureWithAdapter(t *testing.T, wrap func(*faccount.PaperAdapter) ledger.ExecutionAdapter, manualProjection ...bool) *sharedTriggerFixture {
	t.Helper()
	f := &sharedTriggerFixture{price: dnum.NewFromInt(100), bar: 1}
	dir := t.TempDir()
	p := NewProcess()
	f.process = p
	t.Cleanup(p.Close)
	i := ledger.Instrument{ID: "BTC", Version: "v1", Valuation: "linear_perpetual", SettlementCurrency: "USDT", QuantityStep: dnum.RequireFromString("0.1"), ContractSize: dnum.NewFromInt(1), PriceTick: dnum.NewFromInt(1), MoneyScale: 3}
	var err error
	f.adapter, err = faccount.NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	key := ledger.AccountKey{VenueSessionIdentity: dir, Account: "default", SettlementDomain: "USDT"}
	opts := &exacct.SharedExecutionOptions{StorePath: filepath.Join(dir, "ledger.db"), SenderLeaseDir: filepath.Join(dir, "leases"), Adapter: f.adapter, AuthoritativeSnapshot: true, Timing: shortReportTiming()}
	if wrap != nil {
		opts.Adapter = wrap(f.adapter)
	}
	bridge := &biz.SharedOrderBridgeConfig{Version: "v1", Instruments: map[string]ledger.Instrument{"BTC": i}, Strategies: map[string]biz.SharedStrategyBinding{"legacy": {ID: "ts", StakeNAVFraction: dnum.RequireFromString("0.1"), MaxNotional: dnum.NewFromInt(1000)}}, Risk: ledger.PortfolioRisk{MarginRate: dnum.RequireFromString("0.1"), MaxAccountMargin: dnum.NewFromInt(1000), MaxVirtualGross: dnum.NewFromInt(1000), StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"ts": dnum.NewFromInt(1000)}}, Quote: func(id string, now int64) (ledger.VisibleQuote, error) {
		if f.quote != nil {
			return f.quote(id, now)
		}
		return f.baseQuote(id, now)
	}, IntentTTLMS: 1000}
	f.key, f.opts, f.bridge = key, opts, bridge
	f.rt, err = p.NewRuntime(Options{Mode: core.RunModeBackTest, AccountOwnerKey: &key, SharedExecution: opts, SharedOrderBridge: bridge})
	if err != nil {
		t.Fatal(err)
	}
	f.rt.Clock.SetTimeMS(100)
	for _, event := range []ledger.CashEvent{{ID: "deposit", Kind: ledger.ExternalCashChange, AccountDelta: dnum.NewFromInt(1000), Postings: []ledger.CashPosting{{Amount: dnum.NewFromInt(1000)}}, AtMS: 100}, {ID: "allocate", Kind: ledger.CapitalTransfer, Postings: []ledger.CashPosting{{Amount: dnum.NewFromInt(-1000)}, {Strategy: "ts", Amount: dnum.NewFromInt(1000)}}, AtMS: 100}} {
		if err := f.rt.SharedExecution().CashEvent(event); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.rt.SharedExecution().Reconcile("startup", 100); err != nil {
		t.Fatal(err)
	}
	if len(manualProjection) == 0 || !manualProjection[0] {
		orders.InitBridgeOrderMgr(f.rt.BizDeps(), nil)
		f.manager = biz.GetOdMgr(f.rt.Trading, "default")
	}
	f.job = &strat.StratJob{Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "legacy",
		},
	}, Ins: &orm.Instrument{ID: 1, Symbol: "BTC"}, TimeFrame: "ws", Account: "default"}
	engine.Of(f.job).BindRuntimeState(f.rt.Strategies, f.rt.Core, f.rt.Clock)
	engine.Of(f.job).BindRuntimeMarket(f.rt.Market.Prices, f.rt.Clock)
	f.rt.Market.Prices.SetBarPriceAt(100, f.job.Ins, 100)
	return f
}

// tune edits the order-bridge declaration after the runtime and manager exist. The replay manager owns a copy of
// the declaration, so the shared declaration, the runtime's Hub declaration and the manager's copy all change.
func (f *sharedTriggerFixture) tune(edit func(*biz.SharedOrderBridgeConfig)) {
	edit(f.bridge)
	if hb := f.rt.BizDeps().HubOrderBridge; hb != nil {
		edit(&hb.Bridge)
	}
	if m, ok := f.manager.(*orders.TSOrderMgr); ok {
		m.Mu.Lock()
		edit(&m.Config.Bridge)
		m.Mu.Unlock()
	}
}

func (f *sharedTriggerFixture) baseQuote(_ string, now int64) (ledger.VisibleQuote, error) {
	return ledger.VisibleQuote{Bid: f.price, Ask: f.price, AtMS: now, ReceivedMS: now, ValidUntilMS: now + 1000, Bar: f.bar}, nil
}

func (f *sharedTriggerFixture) entry(t *testing.T, req *strat.EnterReq) *ormo.InOutOrder {
	t.Helper()
	if err := engine.Of(f.job).SubmitEnter(req); err != nil {
		t.Fatal(err)
	}
	rows, _, err := f.manager.ProcessOrders(f.job)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("entry rows: %v", rows)
	}
	return rows[0]
}

// view is the order as the registry publishes it now. The unified manager publishes an immutable view per update
// instead of mutating the object a strategy already holds, so a test re-reads it after the account advanced.
func (f *sharedTriggerFixture) view(t *testing.T, od *ormo.InOutOrder) *ormo.InOutOrder {
	t.Helper()
	if err := f.manager.UpdateByDataSeries(nil, nil); err != nil { // fold what the account did on its own
		t.Fatal(err)
	}
	rows, lock := f.rt.Orders.GetOpenODs("default")
	lock.Lock()
	defer lock.Unlock()
	if cur := rows[od.ID]; cur != nil {
		return cur
	}
	return od
}
func (f *sharedTriggerFixture) observe(t *testing.T, price float64, bar int64) {
	t.Helper()
	f.price = dnum.NewFromFloat(price)
	f.bar = bar
	now := 100 + bar
	f.rt.Clock.SetTimeMS(now)
	f.rt.Market.Prices.SetBarPriceAt(now, f.job.Ins, price)
	if err := f.manager.UpdateByDataSeries(nil, &orm.DataSeries{Source: "kline", Sid: 1, TimeFrame: f.job.TimeFrame, TimeMS: now - 1, EndMS: now, Closed: true, Values: map[string]any{"close": price}}); err != nil {
		t.Fatal(err)
	}
}
func (f *sharedTriggerFixture) steps(t *testing.T) int64 {
	t.Helper()
	s, err := f.rt.SharedExecution().Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Lots) == 0 {
		return 0
	}
	return s.Lots[0].SignedSteps
}

func TestSharedLegacyProtectionAndCallbackMatrix(t *testing.T) {
	t.Run("stopbars expires only pending", func(t *testing.T) {
		f := newSharedTriggerFixture(t)
		od := f.entry(t, &strat.EnterReq{Tag: "limit", Amount: 1, OrderType: core.OrderTypeLimit, Limit: 90, StopBars: 2})
		if od.Enter.Filled != 0 {
			t.Fatal("future limit filled early")
		}
		f.observe(t, 100, 3)
		if f.steps(t) != 0 || f.adapter.Metrics().Fills != 0 {
			t.Fatal("StopBars cancellation manufactured fill")
		}
	})
	t.Run("takeprofit partial once", func(t *testing.T) {
		f := newSharedTriggerFixture(t)
		f.entry(t, &strat.EnterReq{Tag: "tp", Amount: 1, TakeProfit: 110, TakeProfitRate: 0.5, TakeProfitTag: "profit"})
		f.observe(t, 109, 2)
		if f.steps(t) != 10 {
			t.Fatal("takeprofit triggered early")
		}
		f.observe(t, 110, 3)
		if f.steps(t) != 5 {
			t.Fatal("takeprofit partial ratio lost")
		}
		f.observe(t, 120, 4)
		if f.steps(t) != 5 {
			t.Fatal("one protection triggered twice")
		}
	})
	t.Run("trailing anchor and activation", func(t *testing.T) {
		f := newSharedTriggerFixture(t)
		f.entry(t, &strat.EnterReq{Tag: "trail", Amount: 1, ActivationPrice: 110, CallbackPct: 10})
		f.observe(t, 105, 2)
		f.observe(t, 115, 3)
		f.observe(t, 120, 4)
		f.observe(t, 109, 5)
		if f.steps(t) != 10 {
			t.Fatal("trailing threshold triggered early")
		}
		f.observe(t, 107, 6)
		if f.steps(t) != 0 {
			t.Fatal("persisted trailing anchor failed")
		}
	})
	t.Run("existing oncheckexit path", func(t *testing.T) {
		f := newSharedTriggerFixture(t)
		f.entry(t, &strat.EnterReq{Tag: "custom", Amount: 1})
		f.job.Strat.OnCheckExit = func(*strat.StratJob, *ormo.InOutOrder) []strat.Opt {
			return []strat.Opt{strat.Tag("check"), strat.Rate(0.5), strat.FilledOnly()}
		}
		if err := strat.CheckCustomExits(f.job); err != nil {
			t.Fatal(err)
		}
		if _, _, err := f.manager.ProcessOrders(f.job); err != nil {
			t.Fatal(err)
		}
		if f.steps(t) != 5 {
			t.Fatal("OnCheckExit escaped shared attribution")
		}
	})
	t.Run("edit stop listener", func(t *testing.T) {
		f := newSharedTriggerFixture(t)
		od := f.entry(t, &strat.EnterReq{Tag: "edit", Amount: 1})
		if err := od.SetStopLoss(&ormo.ExitTrigger{Price: 95, Tag: "edited"}); err != nil {
			t.Fatal(err)
		}
		if err := f.manager.(*orders.TSOrderMgr).LastError(); err != nil {
			t.Fatal(err)
		}
		f.observe(t, 94, 2)
		if f.steps(t) != 0 {
			t.Fatal("edit listener did not persist software protection")
		}
	})
}

func TestSharedTrailingRestoresActualAnchor(t *testing.T) {
	f := newSharedTriggerFixture(t)
	f.entry(t, &strat.EnterReq{Tag: "restart-trail", Amount: 1, ActivationPrice: 110, CallbackPct: 10})
	f.observe(t, 115, 2)
	f.observe(t, 120, 3)
	f.process.Close()
	p := NewProcess()
	defer p.Close()
	rt, err := p.NewRuntime(Options{Mode: core.RunModeBackTest, AccountOwnerKey: &f.key, SharedExecution: f.opts, SharedOrderBridge: f.bridge})
	if err != nil {
		t.Fatal(err)
	}
	f.rt = rt
	rt.Clock.SetTimeMS(104)
	if err := rt.SharedExecution().Reconcile("restart-trailing", 104); err != nil {
		t.Fatal(err)
	}
	orders.InitBridgeOrderMgr(rt.BizDeps(), nil)
	f.manager = biz.GetOdMgr(rt.Trading, "default")
	f.observe(t, 109, 4)
	if f.steps(t) != 10 {
		t.Fatal("restart changed the saved120 anchor")
	}
	f.observe(t, 107, 5)
	if f.steps(t) != 0 {
		t.Fatal("restart lost trailing activation/anchor")
	}
}

func TestSharedRelativeProtectionUsesFilledCostBasis(t *testing.T) {
	f := newSharedTriggerFixture(t)
	f.entry(t, &strat.EnterReq{Tag: "relative", Amount: 1, StopLossVal: 5, Infos: map[string]string{"user-field": "kept"}})
	f.observe(t, 110, 2)
	f.observe(t, 104, 3)
	if f.steps(t) != 10 {
		t.Fatal("relative stop anchored to later110 mark instead of actual100 fill")
	}
	f.observe(t, 94, 4)
	if f.steps(t) != 0 {
		t.Fatal("actual95 stop did not trigger")
	}
}
