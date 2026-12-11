package execution

import (
	"context"
	"fmt"
	"testing"
)

// BenchmarkStoreFill measures one committed partial fill of a real order on the account path (plain
// linear instrument): dedupe, allocation, lot, cash, ledger, checkpoint, and the account book postings.
func BenchmarkStoreFill(b *testing.B) {
	for _, backend := range []string{"MemoryStore", "SQLite"} {
		b.Run(backend, func(b *testing.B) {
			store, orderID, _ := benchmarkStoreSteps(b, backend, int64(b.N)+1)
			ctx := context.Background()
			price, fee := intentPrice("100"), intentPrice("0.01")
			reports := make([]FillReport, b.N)
			for n := range reports {
				reports[n] = FillReport{EventID: fmt.Sprintf("fill-%09d", n), OrderID: orderID, Steps: 1, Price: price, Cost: intentPrice("10"), Fee: fee, AtMS: 20}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for n := range b.N {
				if applied, err := store.ApplyFill(ctx, reports[n]); err != nil || !applied {
					b.Fatal(applied, err)
				}
			}
		})
	}
}

func benchmarkStoreSteps(b *testing.B, backend string, steps int64) (*Store, string, int64) {
	b.Helper()
	key := testIntent(Buy).Account
	var store *Store
	var err error
	if backend == "MemoryStore" {
		store, err = NewMemoryStore(key)
	} else {
		store, err = OpenStoreWithLeaseDir(b.TempDir()+"/execution.db", key, b.TempDir())
	}
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { store.Close() })
	ctx := context.Background()
	instrument := ledgerInstrument()
	if _, err := store.ApplyCashEvent(ctx, CashEvent{ID: "initial", Kind: Reconciliation, AccountDelta: intentPrice("1000000000"), Postings: []CashPosting{{Strategy: "a", Amount: intentPrice("1000000000")}}}); err != nil {
		b.Fatal(err)
	}
	intent := testIntent(Buy)
	intent.ID, intent.Strategy, intent.Lot, intent.Instrument = "current-intent", "a", "active", instrument.ID
	intent.QuantitySteps, intent.State, intent.Conditions.CreatedBar = steps, Eligible, 0
	plan := Plan{ID: "current", Sequence: 1, DecisionMS: 10, ExpiresMS: 1000, Intents: []EligibleIntent{intent}}
	if err := store.SavePlan(ctx, plan); err != nil {
		b.Fatal(err)
	}
	order := OrderIntent{ID: "current", PlanID: plan.ID, Instrument: instrument, Side: Buy, Steps: steps, Observation: ExecutionObservation{Price: intentPrice("100"), AtMS: 10, ValidUntilMS: 1000}, Allocations: []FillAllocation{{ID: "active", IntentID: intent.ID, Strategy: "a", Lot: "active", Side: Buy, Kind: intent.Kind, Steps: steps}}}
	if err := store.PrepareOrder(ctx, order, 10); err != nil {
		b.Fatal(err)
	}
	if err := store.commit(ctx, func(tx *storeTxn) error { return store.setOrderState(tx, order.ID, OrderAcknowledged) }); err != nil {
		b.Fatal(err)
	}
	return store, order.ID, 0
}
