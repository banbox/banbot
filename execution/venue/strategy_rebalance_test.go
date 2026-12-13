package venue

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
)


func strategyService(t testing.TB, memory bool) (*account.SharedAccountBorrow, *PaperAdapter) {
	t.Helper()
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(testIntent(ledger.Buy).Account)
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := NewPaperAdapter(intentPrice("1000"), intentPrice("0"), intentPrice("0"))
	if err != nil {
		t.Fatal(err)
	}
	opts := account.SharedExecutionOptions{Memory: memory, Adapter: adapter, AuthoritativeSnapshot: true}
	if memory && strings.Contains(t.Name(), "/MemoryHistory") {
		opts.HistoryPath = filepath.Join(t.TempDir(), "history.sqlite")
	}
	if !memory {
		opts.StorePath = filepath.Join(t.TempDir(), "execution.db")
		opts.SenderLeaseDir = t.TempDir()
	}
	service, err := account.NewSharedAccount(owner, opts)
	if err != nil {
		t.Fatal(err)
	}
	borrow := service.Borrow()
	t.Cleanup(func() { borrow.Release(); registry.Close(); service.Close() })
	fundStrategies(t, service.AccountStore)
	if err := borrow.Reconcile("ready", 0); err != nil {
		t.Fatal(err)
	}
	if err := borrow.RegisterRiskPolicy("v1", domainRisk()); err != nil {
		t.Fatal(err)
	}
	if err := borrow.RegisterAccountQuotes([]ledger.Instrument{ledgerInstrument()}, func(_ context.Context, _ string, now int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{Bid: intentPrice("100"), Ask: intentPrice("100"), AtMS: now, ReceivedMS: now, ValidUntilMS: 1000, Bar: now}, nil
	}, nil); err != nil {
		t.Fatal(err)
	}
	return borrow, adapter
}


func strategyRequest(strategy ledger.StrategyID, id string, at int64, mode account.TargetUpdateMode, targets ...ledger.ExecutableTarget) account.StrategyRebalance {
	for n := range targets {
		targets[n].Strategy = strategy
	}
	return account.StrategyRebalance{Strategy: strategy, PlanID: id, DecisionMS: at, ExpiresMS: 1000, Mode: mode, Requests: []ledger.InstrumentRebalance{{Instrument: ledgerInstrument(), Targets: targets, Quote: ledger.VisibleQuote{Bid: intentPrice("100"), Ask: intentPrice("100"), AtMS: at, ReceivedMS: at, ValidUntilMS: 1000, Bar: at}}}}
}


func TestStrategyTargetUpdatesAreOwnedAndIdempotent(t *testing.T) {
	for _, memory := range []bool{false, true} {
		name := "SQLite"
		if memory {
			name = "MemoryStore"
		}
		t.Run(name, func(t *testing.T) {
			borrow, venue := strategyService(t, memory)
			a := strategyRequest("a", "a-full", 10, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "first", SignedSteps: 10}, ledger.ExecutableTarget{Lot: "second", SignedSteps: 4})
			if err := borrow.RebalanceStrategy(a, 11); err != nil {
				t.Fatal(err)
			}
			b := strategyRequest("b", "b-full", 20, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "other", SignedSteps: -6})
			if err := borrow.RebalanceStrategy(b, 21); err != nil {
				t.Fatal(err)
			}
			patch := strategyRequest("a", "a-patch", 30, account.StrategyTargetsPatch, ledger.ExecutableTarget{Lot: "first", SignedSteps: 5})
			if err := borrow.RebalanceStrategy(patch, 31); err != nil {
				t.Fatal(err)
			}
			assertLots := func(first, second, other int64) {
				t.Helper()
				snapshot, err := borrow.Snapshot(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				got := map[ledger.VirtualLotID]int64{}
				for _, lot := range snapshot.Lots {
					got[lot.ID] = lot.SignedSteps
				}
				if got["first"] != first || got["second"] != second || got["other"] != other {
					t.Fatal("target update changed another lot", got)
				}
				assertNAVConservation(t, snapshot, "100")
			}
			assertLots(5, 4, -6)
			full := strategyRequest("a", "a-replace", 40, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "first", SignedSteps: 2})
			if err := borrow.RebalanceStrategy(full, 41); err != nil {
				t.Fatal(err)
			}
			assertLots(2, 0, -6)
			empty := account.StrategyRebalance{Strategy: "a", PlanID: "a-empty", DecisionMS: 50, ExpiresMS: 1000, Mode: account.StrategyTargetsFull}
			if err := borrow.RebalanceStrategy(empty, 51); err != nil {
				t.Fatal(err)
			}
			assertLots(0, 0, -6)
			before := venue.Metrics().Fills
			if err := borrow.RebalanceStrategy(patch, 60); err != nil {
				t.Fatal("retry after unrelated revision lost original plan", err)
			}
			if venue.Metrics().Fills != before {
				t.Fatal("old revision re-executed targets")
			}
			assertLots(0, 0, -6)
			patch.Requests[0].Targets[0].SignedSteps = 8
			if _, err := borrow.PrepareStrategy(patch); err == nil {
				t.Fatal("reused revision changed target")
			}
			foreign := strategyRequest("a", "foreign", 60, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "bad", SignedSteps: 1})
			foreign.Requests[0].Targets[0].Strategy = "b"
			if _, err := borrow.PrepareStrategy(foreign); err == nil {
				t.Fatal("caller submitted another strategy's target")
			}
		})
	}
}


func TestStrategyUpdateKeepsOriginalPendingConditions(t *testing.T) {
	for _, memory := range []bool{false, true} {
		name := "SQLite"
		if memory {
			name = "MemoryStore"
		}
		t.Run(name, func(t *testing.T) {
			borrow, _ := strategyService(t, memory)
			pending := strategyRequest("b", "pending", 10, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "pending", SignedSteps: -6})
			pending.ExpiresMS = 50
			constraint := ledger.EligibleIntent{ID: "original", Account: testIntent(ledger.Buy).Account, Strategy: "b", Lot: "pending", Instrument: "BTC", Kind: ledger.EntryIntent, Side: ledger.Sell, QuantitySteps: 6, State: ledger.Eligible, Conditions: ledger.IntentConditions{Limit: intentPrice("100"), CreatedBar: 10, StopBars: 5}}
			pending.Requests[0].IntentConstraints = []ledger.EligibleIntent{constraint}
			if _, err := borrow.PrepareStrategy(pending); err != nil {
				t.Fatal(err)
			}
			request := strategyRequest("a", "later", 20, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "a", SignedSteps: 1})
			if _, err := borrow.PrepareStrategy(request); err == nil {
				t.Fatal("other strategy expiry/StopBars renewed")
			}
			plan, err := borrow.LatestPlan(context.Background())
			if err != nil || plan.ID != "pending" {
				t.Fatal("rejected revision replaced pending plan", plan.ID, err)
			}
			if _, err := borrow.Service().AccountStore.StrategyCheckpoint(context.Background(), "a", "target-revision:later"); !errors.Is(err, sql.ErrNoRows) {
				t.Fatal("rejected source revision escaped transaction", err)
			}
			request.DecisionMS = 12
			request.Requests[0].Quote.AtMS = 12
			request.Requests[0].Quote.ReceivedMS = 12
			request.Requests[0].Quote.Bar = 12
			prepared, err := borrow.PrepareStrategy(request)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, c := range prepared.Plan.ContributorConstraints {
				if c.Strategy == "b" {
					found = true
					if c.Conditions.CreatedBar != 10 || c.Conditions.StopBars != 5 || c.Conditions.ExpiresAtMS != 50 || !c.Conditions.Limit.Equal(intentPrice("100")) {
						t.Fatal("original conditions changed", c.Conditions)
					}
				}
			}
			if !found {
				t.Fatal("carried contributor lost original conditions")
			}
		})
	}
}
