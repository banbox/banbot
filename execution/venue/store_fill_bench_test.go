package venue

import (
	"context"
	"fmt"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
)

// BenchmarkStoreFill measures one committed partial fill of a real order on the account path (plain
// linear instrument): dedupe, allocation, lot, cash, ledger, checkpoint, and the account book postings.
func BenchmarkStoreFill(b *testing.B) {
	for _, backend := range []string{"MemoryStore", "SQLite"} {
		b.Run(backend, func(b *testing.B) {
			store, orderID, _ := benchmarkStoreSteps(b, backend, int64(b.N)+1)
			ctx := context.Background()
			price, fee := intentPrice("100"), intentPrice("0.01")
			reports := make([]ledger.FillReport, b.N)
			for n := range reports {
				reports[n] = ledger.FillReport{EventID: fmt.Sprintf("fill-%09d", n), OrderID: orderID, Steps: 1, Price: price, Cost: intentPrice("10"), Fee: fee, AtMS: 20}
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

// BenchmarkStoreFillGroup is the group commit: one transaction of 8 fills against 8 single-fill transactions.
func BenchmarkStoreFillGroup(b *testing.B) {
	for _, group := range []int{1, 8} {
		b.Run(fmt.Sprintf("group%d", group), func(b *testing.B) {
			store, orderID, _ := benchmarkStoreSteps(b, "SQLite", int64(b.N)*8+8)
			ctx := context.Background()
			price, fee := intentPrice("100"), intentPrice("0.01")
			b.ReportAllocs()
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				reports := make([]ledger.FillReport, 8)
				for i := range reports {
					reports[i] = ledger.FillReport{EventID: fmt.Sprintf("fill-%09d-%d", n, i), OrderID: orderID, Steps: 1, Price: price, Cost: intentPrice("10"), Fee: fee, AtMS: 20}
				}
				for i := 0; i < 8; i += group {
					if _, err := applyGroup(store, ctx, reports[i:i+group]); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func applyGroup(store *storepkg.Store, ctx context.Context, reports []ledger.FillReport) ([]bool, error) {
	if len(reports) == 1 {
		ok, err := store.ApplyFill(ctx, reports[0])
		return []bool{ok}, err
	}
	return store.ApplyFills(ctx, reports)
}


func benchmarkStoreSteps(b *testing.B, backend string, steps int64) (*storepkg.Store, string, int64) {
	b.Helper()
	key := testIntent(ledger.Buy).Account
	var store *storepkg.Store
	var err error
	if backend == "MemoryStore" {
		store, err = storepkg.NewMemoryStore(key)
	} else {
		store, err = storepkg.OpenStoreWithLeaseDir(b.TempDir()+"/execution.db", key, b.TempDir())
	}
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { store.Close() })
	ctx := context.Background()
	instrument := ledgerInstrument()
	if _, err := store.ApplyCashEvent(ctx, ledger.CashEvent{ID: "initial", Kind: ledger.Reconciliation, AccountDelta: intentPrice("1000000000"), Postings: []ledger.CashPosting{{Strategy: "a", Amount: intentPrice("1000000000")}}}); err != nil {
		b.Fatal(err)
	}
	intent := testIntent(ledger.Buy)
	intent.ID, intent.Strategy, intent.Lot, intent.Instrument = "current-intent", "a", "active", instrument.ID
	intent.QuantitySteps, intent.State, intent.Conditions.CreatedBar = steps, ledger.Eligible, 0
	plan := ledger.Plan{ID: "current", Sequence: 1, DecisionMS: 10, ExpiresMS: 1000, Intents: []ledger.EligibleIntent{intent}}
	if err := store.SavePlan(ctx, plan); err != nil {
		b.Fatal(err)
	}
	order := ledger.OrderIntent{ID: "current", PlanID: plan.ID, Instrument: instrument, Side: ledger.Buy, Steps: steps, Observation: ledger.ExecutionObservation{Price: intentPrice("100"), AtMS: 10, ValidUntilMS: 1000}, Allocations: []ledger.FillAllocation{{ID: "active", IntentID: intent.ID, Strategy: "a", Lot: "active", Side: ledger.Buy, Kind: intent.Kind, Steps: steps}}}
	if err := store.PrepareOrder(ctx, order, 10); err != nil {
		b.Fatal(err)
	}
	if err := store.Commit(ctx, func(tx *storepkg.StoreTxn) error { return store.SetOrderState(tx, order.ID, ledger.OrderAcknowledged) }); err != nil {
		b.Fatal(err)
	}
	return store, order.ID, 0
}
