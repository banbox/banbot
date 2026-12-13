package runtime

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	ords "github.com/banbox/banbot/biz/orders"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	faccount "github.com/banbox/banbot/factor/account"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

type sharedCaptureAdapter struct {
	ledger.ExecutionAdapter
	orders []ledger.OrderIntent
}

func (a *sharedCaptureAdapter) Submit(ctx context.Context, o ledger.OrderIntent, client string) (ledger.SubmitReceipt, error) {
	a.orders = append(a.orders, o)
	return a.ExecutionAdapter.Submit(ctx, o, client)
}

func TestSharedStratJobEntryStopExitPreservesFactorShort(t *testing.T) {
	dir := t.TempDir()
	p := NewProcess()
	defer p.Close()
	instrument := ledger.Instrument{ID: "BTC/USDT", Version: "v1", Valuation: "linear_perpetual", SettlementCurrency: "USDT", QuantityStep: dnum.RequireFromString("0.1"), ContractSize: dnum.NewFromInt(1), PriceTick: dnum.NewFromInt(1), MoneyScale: 3}
	price := dnum.NewFromInt(100)
	bar := int64(1)
	quote := func(_ string, now int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{Bid: price, Ask: price, AtMS: now, ReceivedMS: now, ValidUntilMS: now + 1000, Bar: bar}, nil
	}
	risk := ledger.PortfolioRisk{MarginRate: dnum.RequireFromString("0.1"), MaxAccountMargin: dnum.NewFromInt(1000), MaxVirtualGross: dnum.NewFromInt(2000), StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"ts": dnum.NewFromInt(1000), "cs": dnum.NewFromInt(1000)}}
	adapter, err := faccount.NewPaperAdapter(dnum.NewFromInt(1000), dnum.RequireFromString("0.001"), dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	capture := &sharedCaptureAdapter{ExecutionAdapter: adapter}
	key := ledger.AccountKey{VenueSessionIdentity: dir, Account: "default", SettlementDomain: "USDT"}
	opts := account.SharedExecutionOptions{StorePath: filepath.Join(dir, "ledger.db"), SenderLeaseDir: filepath.Join(dir, "leases"), Adapter: capture, AuthoritativeSnapshot: true}
	bridge := &biz.SharedOrderBridgeConfig{Version: "v1", Instruments: map[string]ledger.Instrument{instrument.ID: instrument}, Strategies: map[string]biz.SharedStrategyBinding{"legacy": {ID: "ts", StakeNAVFraction: dnum.RequireFromString("0.1"), MaxNotional: dnum.NewFromInt(1000)}}, Risk: risk, Quote: quote, IntentTTLMS: 1000}
	rt, err := p.NewRuntime(Options{Mode: core.RunModeBackTest, AccountOwnerKey: &key, SharedExecution: &opts, SharedOrderBridge: bridge})
	if err != nil {
		t.Fatal(err)
	}
	rt.Clock.SetTimeMS(100)
	account := rt.SharedExecution()
	if err := account.CashEvent(ledger.CashEvent{ID: "deposit", Kind: ledger.ExternalCashChange, AccountDelta: dnum.NewFromInt(1000), Postings: []ledger.CashPosting{{Amount: dnum.NewFromInt(1000)}}, AtMS: 100}); err != nil {
		t.Fatal(err)
	}
	if err := account.CashEvent(ledger.CashEvent{ID: "allocate", Kind: ledger.CapitalTransfer, Postings: []ledger.CashPosting{{Amount: dnum.NewFromInt(-1000)}, {Strategy: "ts", Amount: dnum.NewFromInt(500)}, {Strategy: "cs", Amount: dnum.NewFromInt(500)}}, AtMS: 100}); err != nil {
		t.Fatal(err)
	}
	if err := account.Reconcile("startup", 100); err != nil {
		t.Fatal(err)
	}
	var callbacks []bool
	var callbackExits []float64
	ords.InitBridgeOrderMgr(rt.BizDeps(), func(od *ormo.InOutOrder, entry bool) {
		callbacks = append(callbacks, entry)
		if !entry && od.Exit != nil {
			callbackExits = append(callbackExits, od.Exit.Filled)
		}
	})
	manager := biz.GetOdMgr(rt.Trading, "default")
	if _, ok := manager.(*ords.SharedOrderMgr); !ok {
		t.Fatal("legacy callback installed independent local manager")
	}
	if err := account.RegisterRiskPolicy("shared-risk-v1", risk); err != nil {
		t.Fatal(err)
	}
	job := &strat.StratJob{Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "legacy",
		},
	}, Ins: &orm.Instrument{ID: 1, Symbol: instrument.ID}, TimeFrame: "1m", Account: "default"}
	engine.Of(job).BindRuntimeState(rt.Strategies, rt.Core, rt.Clock)
	engine.Of(job).BindRuntimeMarket(rt.Market.Prices, rt.Clock)
	job.ExgStopLoss = true
	rt.Market.Prices.SetBarPriceAt(100, job.Ins, 100)
	job.Strat.OnBar = func(s *strat.StratJob) {
		if err := s.Orders().Open(&strat.EnterReq{Tag: "signal", Amount: 1, StopLoss: 95}); err != nil {
			t.Fatal(err)
		}
	}
	job.Strat.OnBar(job)
	entries, _, e := manager.ProcessOrders(job)
	if e != nil {
		t.Fatal(e)
	}
	if len(entries) != 1 || entries[0] == nil || entries[0].Enter.Filled != 1 {
		t.Fatalf("legacy callback entry projection missing: %#v", entries)
	}
	rt.Clock.SetTimeMS(101)
	q, _ := quote(instrument.ID, 101)
	risk.Marks = map[string]dnum.Dec{instrument.ID: price}
	if err := account.Rebalance(ledger.CombinedRebalance{PlanID: "factor-short", DecisionMS: 101, ExpiresMS: 1000, Requests: []ledger.InstrumentRebalance{{Instrument: instrument, Quote: q, Targets: []ledger.ExecutableTarget{{Strategy: "ts", Lot: ledger.VirtualLotID(entries[0].Info["shared_lot"].(string)), SignedSteps: 10}, {Strategy: "cs", Lot: "factor-lot", SignedSteps: -6}}}}, Risk: risk}, 101); err != nil {
		t.Fatal(err)
	}
	beforeStop, err := account.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(beforeStop.ActualPositions) != 1 || beforeStop.ActualPositions[0].SignedSteps != 4 {
		t.Fatal("TS+1 and CS-0.6 did not net to +0.4")
	}
	price = dnum.NewFromInt(90)
	bar = 2
	rt.Clock.SetTimeMS(102)
	if e := manager.UpdateByDataSeries(entries, &orm.DataSeries{Source: "kline", Sid: 1, TimeFrame: "1m", TimeMS: 101, EndMS: 102, Closed: true, Values: map[string]any{"close": 90.0}}); e != nil {
		t.Fatal(e)
	}
	snapshot, err := account.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Lots) != 1 || snapshot.Lots[0].Strategy != "cs" || snapshot.Lots[0].SignedSteps != -6 || len(snapshot.ActualPositions) != 1 || snapshot.ActualPositions[0].SignedSteps != -6 {
		t.Fatalf("TS stop changed factor attribution: %#v", snapshot)
	}
	if len(callbacks) != 3 || !callbacks[0] || callbacks[1] || callbacks[2] {
		t.Fatalf("commit fill callbacks: %v", callbacks)
	}
	if len(capture.orders) != 4 {
		t.Fatalf("unexpected venue submit count: %d", len(capture.orders))
	}
	decrease, increase := capture.orders[2], capture.orders[3]
	if decrease.Side != ledger.Sell || decrease.Steps != 4 || !decrease.ReduceOnly || increase.Side != ledger.Sell || increase.Steps != 6 || increase.ReduceOnly || len(increase.RequiresFilled) != 1 || increase.RequiresFilled[0] != decrease.ID {
		t.Fatalf("actual bridge reversal legs: %#v %#v", decrease, increase)
	}
	if len(callbackExits) != 2 || callbackExits[0] != 0.4 || callbackExits[1] != 1 {
		t.Fatalf("callback cumulative exits %v", callbackExits)
	}
	rt.Clock.SetTimeMS(103)
	q, _ = quote(instrument.ID, 103)
	latest, err := account.LatestPlan(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var tsLot ledger.VirtualLotID
	for _, target := range latest.Targets {
		if target.Strategy == "ts" {
			tsLot = target.Lot
		}
	}
	if err := account.Rebalance(ledger.CombinedRebalance{PlanID: "factor-shrink", DecisionMS: 103, ExpiresMS: 1000, Requests: []ledger.InstrumentRebalance{{Instrument: instrument, Quote: q, Targets: []ledger.ExecutableTarget{{Strategy: "ts", Lot: tsLot, SignedSteps: 0}, {Strategy: "cs", Lot: "factor-lot", SignedSteps: -2}}}}, Risk: risk}, 103); err != nil {
		t.Fatal(err)
	}
	beforeDuplicate, err := account.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := account.ApplyTrade(adapter.Metrics().LastFill); err != nil {
		t.Fatal(err)
	}
	afterDuplicate, err := account.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if beforeDuplicate.Checkpoint != afterDuplicate.Checkpoint || len(afterDuplicate.Lots) != 1 || afterDuplicate.Lots[0].SignedSteps != -2 || afterDuplicate.ActualPositions[0].SignedSteps != -2 || !afterDuplicate.AccountSettledCash.Equal(dnum.RequireFromString("995.714")) {
		t.Fatalf("factor shrink/duplicate report changed cash attribution: %#v", afterDuplicate)
	}
	tsTotals, err := account.StrategyTotals(context.Background(), "ts")
	if err != nil {
		t.Fatal(err)
	}
	csTotals, err := account.StrategyTotals(context.Background(), "cs")
	if err != nil {
		t.Fatal(err)
	}
	if !tsTotals.Fees.Equal(dnum.RequireFromString("0.19")) || !csTotals.Fees.Equal(dnum.RequireFromString("0.096")) {
		t.Fatalf("per-strategy fees: %s/%s", tsTotals.Fees, csTotals.Fees)
	}
	p.Close()
	p2 := NewProcess()
	defer p2.Close()
	restarted, err := p2.NewRuntime(Options{Mode: core.RunModeBackTest, AccountOwnerKey: &key, SharedExecution: &opts, SharedOrderBridge: bridge})
	if err != nil {
		t.Fatal(err)
	}
	restarted.Clock.SetTimeMS(103)
	if err := restarted.SharedExecution().Reconcile("restart", 103); err != nil {
		t.Fatal(err)
	}
	ords.InitBridgeOrderMgr(restarted.BizDeps(), func(*ormo.InOutOrder, bool) { t.Fatal("restore replayed trade-generating callback") })
	if len(capture.orders) != 5 {
		t.Fatal("restart repeated venue send")
	}
	restored, lock := restarted.Orders.GetOpenODs("default")
	lock.Lock()
	row := restored[entries[0].ID]
	lock.Unlock()
	if row == nil || row.Enter.Filled != 1 || row.Exit == nil || row.Exit.Filled != 1 || row.Status != ormo.InOutStatusFullExit {
		t.Fatalf("restart lost committed virtual exit projection: %#v", row)
	}
}
