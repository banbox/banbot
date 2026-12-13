package runner

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/testkit"
	faccount "github.com/banbox/banbot/factor/account"
	"github.com/banbox/banbot/factor/backtest"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
)

func patchPortfolio(t *testing.T, sequence uint64, mode fportfolio.PortfolioMode, nav float64, weights map[int32]float64) *fportfolio.TargetPortfolio {
	t.Helper()
	p, err := fportfolio.NewTargetPortfolio(fportfolio.PortfolioSpec{StrategyID: "s", AccountID: "a", DecisionTime: 10, ExecutableAt: 11, ExpireAt: 100, PlanSequence: sequence, SnapshotID: "snap", PlanHash: "p", FactorPlanHash: "f", UniverseVersion: "u", Budget: fportfolio.FrozenBudget{Version: "b", Currency: "USD", NAV: nav}, Mode: mode}, weights)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLivePatchDoesNotWaitForOmittedQuote(t *testing.T) {
	sink := &LiveSink{}
	l := &Live{sink: sink, previous: patchPortfolio(t, 1, fportfolio.Full, 1000, map[int32]float64{1: .5}), pending: patchPortfolio(t, 2, fportfolio.Patch, 1500, map[int32]float64{2: .2}), quotes: map[int32]backtest.Quote{2: {AtMS: 20, AvailableAt: 20, Price: 100}}}
	l.bindStep()
	if err := l.settle(context.Background(), 20); err != nil {
		t.Fatal(err)
	}
	if len(sink.targets) != 1 || l.pending != nil || l.previous.Targets()[1] != .5 {
		t.Fatal("Patch waited for omitted quote or lost Full history")
	}
}

func TestAccountPatchKeepsDriftedQuantityAndAbsoluteTarget(t *testing.T) {
	c := paperConfig(t, ArchiveConfig(t, false))
	c.Manifest.Costs.FeeRate = 0
	c.Manifest.Costs.SlippageRate = 0
	sink, done, err := NewPaperSink(context.Background(), c)
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	ctx := context.Background()
	makePortfolio := func(sequence uint64, mode fportfolio.PortfolioMode, nav float64, weights map[int32]float64) *fportfolio.TargetPortfolio {
		p := patchPortfolio(t, sequence, mode, nav, weights)
		sp := p.Spec()
		sp.AccountID = c.AccountID
		sp.StrategyID = c.StrategyID
		p, err := fportfolio.NewTargetPortfolio(sp, weights)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	q := backtest.Quote{AtMS: 11, AvailableAt: 11, Price: 100}
	if err = sink.ObserveQuote(ctx, 1, q, 11); err != nil {
		t.Fatal(err)
	}
	if err = sink.ProcessSnapshot(ctx, makePortfolio(1, fportfolio.Full, 10000, map[int32]float64{1: .5}), map[int32]backtest.Quote{1: q}, 11); err != nil {
		t.Fatal(err)
	}
	if err = sink.ObserveQuote(ctx, 1, backtest.Quote{AtMS: 20, AvailableAt: 20, Price: 200}, 20); err != nil {
		t.Fatal(err)
	}
	q = backtest.Quote{AtMS: 20, AvailableAt: 20, Price: 100}
	if err = sink.ObserveQuote(ctx, 2, q, 20); err != nil {
		t.Fatal(err)
	}
	if err = sink.ProcessSnapshot(ctx, makePortfolio(2, fportfolio.Patch, 15000, map[int32]float64{2: .2}), map[int32]backtest.Quote{2: q}, 20); err != nil {
		t.Fatal(err)
	}
	state, err := sink.StrategyState(ctx, 20)
	if err != nil {
		t.Fatal(err)
	}
	if state.Quantities[1] != 50 || state.Quantities[2] != 30 || state.NAV != 15000 {
		t.Fatalf("Patch drifted quantity: %+v", state)
	}
	plan, err := sink.Account.LatestPlan(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var steps int64
	for _, target := range plan.Targets {
		if target.Instrument == sink.Instruments[1].ID {
			steps += target.SignedSteps
		}
	}
	if steps != 5000 {
		t.Fatalf("absolute target resized: %d", steps)
	}
}

func TestPaperLimitRestsAcrossSlippageAndTickCrossingWithoutMutation(t *testing.T) {
	for _, side := range []ledger.OrderSide{ledger.Buy, ledger.Sell} {
		for _, slip := range []string{"0.01", "0"} {
			t.Run(string(side)+slip, func(t *testing.T) {
				a, _ := faccount.NewPaperAdapter(dnum.NewFromInt(1000), dnum.RequireFromString("0.01"), dnum.RequireFromString(slip))
				price, limit := "100", "100"
				if slip == "0" {
					if side == ledger.Buy {
						price, limit = "100.1", "100.2"
					} else {
						price, limit = "99.9", "99.8"
					}
				}
				o := ledger.OrderIntent{ID: "o", Instrument: ledger.Instrument{ID: "i", Version: "v1", Valuation: "linear_perpetual", SettlementCurrency: "USD", QuantityStep: dnum.NewFromInt(1), ContractSize: dnum.NewFromInt(1), PriceTick: dnum.NewFromInt(1), MoneyScale: 8}, Side: side, Steps: 1, Limit: dnum.RequireFromString(limit), Observation: ledger.ExecutionObservation{Price: dnum.RequireFromString(price), AtMS: 11}, SubmitAtMS: 11}
				r, err := a.Submit(context.Background(), o, "c")
				if err != nil {
					t.Fatal(err)
				}
				if r.Rejected || r.ExchangeID == "" || len(r.Fills) != 0 || a.Metrics().Fills != 0 {
					t.Fatal("nonmarketable limit must rest without an out-of-limit fill", r)
				}
				snap, err := a.Snapshot(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				if snap.Cash != "1000" || len(snap.Positions) != 0 || len(snap.OpenOrders) != 1 {
					t.Fatalf("resting limit mutated account or lost reservation: %+v", snap)
				}
				if slip == "0" {
					bound := dnum.RequireFromString(limit)
					ids, err := a.AdvanceQuote(context.Background(), "i", ledger.VisibleQuote{Bid: bound, Ask: bound, AtMS: 12, ReceivedMS: 12, ValidUntilMS: 100}, 12)
					if err != nil || len(ids) != 0 || a.Metrics().Fills != 0 {
						t.Fatalf("fractional-bound quote filled before executable tick: ids=%v metrics=%+v err=%v", ids, a.Metrics(), err)
					}
					retry, err := a.Submit(context.Background(), o, "c")
					if err != nil || retry.Rejected || len(retry.Fills) != 0 {
						t.Fatalf("resting-price rounding changed original submission identity: %+v %v", retry, err)
					}
				}
				// A wider limit accepts the same tick-rounded price and charges fees.
				fillPrice := dnum.NewFromInt(101)
				if side == ledger.Sell {
					fillPrice = dnum.NewFromInt(99)
				}
				o.Limit = fillPrice
				o.ID = "wider-limit"
				r, err = a.Submit(context.Background(), o, "accepted")
				if err != nil || r.Rejected || len(r.Fills) != 1 {
					t.Fatalf("valid limit rejected: %+v %v", r, err)
				}
				fee := fillPrice.Mul(dnum.RequireFromString("0.01"))
				if !r.Fills[0].Price.Equal(fillPrice) || !r.Fills[0].Fee.Equal(fee) {
					t.Fatalf("tick/fee changed: %+v", r.Fills[0])
				}
				visible := dnum.NewFromInt(100)
				ids, err := a.AdvanceQuote(context.Background(), "i", ledger.VisibleQuote{Bid: visible, Ask: visible, AtMS: 13, ReceivedMS: 13, ValidUntilMS: 100}, 13)
				if err != nil || len(ids) != 1 || ids[0] != "o" {
					t.Fatalf("later limit-touch quote did not fill original resting order: %v %v", ids, err)
				}
				final, err := a.Query(context.Background(), "c", "paper:o")
				if err != nil || final.Receipt.Rejected || len(final.Receipt.Fills) != 1 || !final.Receipt.Fills[0].Price.Equal(visible) || a.Metrics().Fills != 2 {
					t.Fatalf("resting order did not fill at its bound: %+v %v", final, err)
				}
			})
		}
	}
}

func TestPaperLimitRestingAndCancellationPersistWithoutLedgerFill(t *testing.T) {
	ctx := context.Background()
	key := ledger.AccountKey{VenueSessionIdentity: "paper-limit", Account: "a", SettlementDomain: "USD"}
	store, err := testkit.OpenStore(filepath.Join(t.TempDir(), "ledger.db"), key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	registry := &account.AccountRegistry{}
	handle, err := registry.Acquire(key)
	if err != nil {
		t.Fatal(err)
	}
	defer registry.Close()
	a, _ := faccount.NewPaperAdapter(dnum.NewFromInt(1000), dnum.RequireFromString("0.01"), dnum.RequireFromString("0.01"))
	i := ledger.Instrument{ID: "i", Version: "v", Valuation: "linear_perpetual", SettlementCurrency: "USD", QuantityStep: dnum.NewFromInt(1), ContractSize: dnum.NewFromInt(1), PriceTick: dnum.NewFromInt(1), MoneyScale: 8}
	intent := ledger.EligibleIntent{ID: "intent", Account: key, Strategy: "s", Lot: "lot", Instrument: i.ID, Side: ledger.Buy, Kind: ledger.EntryIntent, QuantitySteps: 1, State: ledger.Eligible, Conditions: ledger.IntentConditions{Limit: dnum.NewFromInt(100)}}
	plan := ledger.Plan{ID: "plan", Sequence: 1, DecisionMS: 10, ExpiresMS: 100, Intents: []ledger.EligibleIntent{intent}}
	order := ledger.OrderIntent{ID: "order", PlanID: plan.ID, Instrument: i, Side: ledger.Buy, Steps: 1, Limit: dnum.NewFromInt(100), Observation: ledger.ExecutionObservation{Price: dnum.NewFromInt(100), AtMS: 11, ValidUntilMS: 100}, Allocations: []ledger.FillAllocation{{ID: "allocation", IntentID: intent.ID, Strategy: intent.Strategy, Lot: intent.Lot, Side: intent.Side, Kind: intent.Kind, Steps: 1}}}
	if err = store.SavePlan(ctx, plan); err != nil {
		t.Fatal(err)
	}
	if err = store.PrepareOrder(ctx, order, 11); err != nil {
		t.Fatal(err)
	}
	owner := &account.OwnerExecutor{Store: store, Handle: handle, Token: handle.Token(), Adapter: a}
	if err = owner.Send(order.ID, 11); err != nil {
		t.Fatal(err)
	}
	stored, err := store.Order(ctx, order.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.State != ledger.OrderAcknowledged || stored.FilledSteps != 0 || !stored.ReportedFee.IsZero() {
		t.Fatalf("phantom fill: %+v", stored)
	}
	snap, err := store.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Lots) != 0 || len(snap.ActualPositions) != 0 || !snap.AccountSettledCash.IsZero() || a.Metrics().Fills != 0 {
		t.Fatalf("resting order posted ledger fill: %+v", snap)
	}
	if err := owner.Cancel(order.ID, 12); err != nil {
		t.Fatal(err)
	}
	stored, err = store.Order(ctx, order.ID)
	if err != nil || stored.State != ledger.OrderCanceled || stored.FilledSteps != 0 || !stored.ReportedFee.IsZero() {
		t.Fatalf("resting limit cancellation did not persist without fills: %+v %v", stored, err)
	}
	snap, err = store.Snapshot(ctx)
	if err != nil || len(snap.Orders) != 0 || len(snap.Lots) != 0 || len(snap.ActualPositions) != 0 || !snap.AccountSettledCash.IsZero() || a.Metrics().Fills != 0 {
		t.Fatalf("canceled resting limit posted phantom ledger fill: %+v %v", snap, err)
	}
}

func TestPaperRestingLimitRoundsHighPrecisionBoundsExactly(t *testing.T) {
	for _, test := range []struct {
		name, limit, executable string
		side                    ledger.OrderSide
	}{
		{"buy-below-first-tick", "0.999999999999999999", "0", ledger.Buy},
		{"buy-below-second-tick", "1.999999999999999999", "1", ledger.Buy},
		{"sell-above-first-tick", "1.000000000000000001", "2", ledger.Sell},
		{"sell-above-second-tick", "2.000000000000000001", "3", ledger.Sell},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			adapter, err := faccount.NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
			if err != nil {
				t.Fatal(err)
			}
			price := dnum.NewFromInt(3)
			if test.side == ledger.Sell {
				price = dnum.NewFromInt(1)
			}
			bound := dnum.RequireFromString(test.limit)
			order := ledger.OrderIntent{ID: "precision", Instrument: ledger.Instrument{ID: "i", Version: "v1", Valuation: "linear_perpetual", SettlementCurrency: "USD", QuantityStep: dnum.NewFromInt(1), ContractSize: dnum.NewFromInt(1), PriceTick: dnum.NewFromInt(1), MoneyScale: 8}, Side: test.side, Steps: 1, Limit: bound, Observation: ledger.ExecutionObservation{Price: price, AtMS: 10}, SubmitAtMS: 10}
			receipt, err := adapter.Submit(ctx, order, "precision-client")
			if err != nil || receipt.Rejected || len(receipt.Fills) != 0 {
				t.Fatalf("limit did not rest: %+v %v", receipt, err)
			}
			ids, err := adapter.AdvanceQuote(ctx, "i", ledger.VisibleQuote{Bid: bound, Ask: bound, AtMS: 11, ReceivedMS: 11, ValidUntilMS: 100}, 11)
			if err != nil || len(ids) != 0 {
				t.Fatalf("fractional boundary filled before inward tick: %v %v", ids, err)
			}
			snapshot, err := adapter.Snapshot(ctx)
			if err != nil || snapshot.Cash != "1000" || len(snapshot.Positions) != 0 || len(snapshot.OpenOrders) != 1 || adapter.Metrics().Fills != 0 {
				t.Fatalf("fractional boundary mutated venue: %+v metrics=%+v err=%v", snapshot, adapter.Metrics(), err)
			}
			executable := dnum.RequireFromString(test.executable)
			if !executable.IsPositive() {
				ids, err = adapter.AdvanceQuote(ctx, "i", ledger.VisibleQuote{Bid: dnum.NewFromInt(1), Ask: dnum.NewFromInt(1), AtMS: 12, ReceivedMS: 12, ValidUntilMS: 100}, 12)
				if err != nil || len(ids) != 0 || adapter.Metrics().Fills != 0 {
					t.Fatal("sub-tick buy limit executed above original bound", ids, err)
				}
				return
			}
			ids, err = adapter.AdvanceQuote(ctx, "i", ledger.VisibleQuote{Bid: executable, Ask: executable, AtMS: 12, ReceivedMS: 12, ValidUntilMS: 100}, 12)
			if err != nil || len(ids) != 1 || ids[0] != order.ID {
				t.Fatal("inward executable tick did not fill", ids, err)
			}
			result, err := adapter.Query(ctx, "precision-client", receipt.ExchangeID)
			if err != nil || len(result.Receipt.Fills) != 1 || !result.Receipt.Fills[0].Price.Equal(executable) {
				t.Fatalf("fill lost exact inward tick: %+v %v", result, err)
			}
		})
	}
}
