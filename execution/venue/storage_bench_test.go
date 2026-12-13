package venue

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
)

// The seed retains terminal orders, closed lots and committed audit events.
// Timed operations exercise public account APIs with a fixed active set.
func benchmarkStore(b *testing.B, backend string, history int) (*storepkg.Store, string, int64) {
	b.Helper()
	key := testIntent(ledger.Buy).Account
	var store *storepkg.Store
	var err error
	if backend == "MemoryStore" {
		store, err = storepkg.NewMemoryStore(key)
	} else {
		store, err = storepkg.OpenStoreWithLeaseDir(filepath.Join(b.TempDir(), "execution.db"), key, b.TempDir())
	}
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { store.Close() })
	ctx := context.Background()
	instrument := ledgerInstrument()
	err = store.Commit(ctx, func(tx *storepkg.StoreTxn) error {
		for n := range history {
			id := fmt.Sprintf("history-%06d", n)
			planBody, _ := ledger.Payload(ledger.Plan{ID: id, Sequence: int64(n), DecisionMS: 10, ExpiresMS: 1000})
			if err := tx.Repo.InsertPlan(id, int64(n), planBody); err != nil {
				return err
			}
			orderBody, _ := ledger.Payload(ledger.OrderIntent{ID: id, PlanID: id, Instrument: instrument, Side: ledger.Buy, Steps: 1})
			if err := tx.Repo.InsertOrder(id, id, orderBody, "client-"+id, ledger.OrderFilled); err != nil {
				return err
			}
			lotBody, _ := ledger.Payload(ledger.VirtualLot{Strategy: "a", ID: ledger.VirtualLotID(id), Instrument: instrument})
			if err := tx.Repo.PutLot("a", ledger.VirtualLotID(id), 0, lotBody); err != nil {
				return err
			}
			if err := tx.Repo.InsertOrderEvent(id, "ArchivedAudit", `{}`, ""); err != nil {
				return err
			}
			if err := store.CommitAccountEvent(tx, id, intentPrice("0"), nil); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	intent := testIntent(ledger.Buy)
	intent.ID, intent.Strategy, intent.Lot, intent.Instrument = "current-intent", "a", "active", instrument.ID
	intent.QuantitySteps, intent.State, intent.Conditions.CreatedBar = 1, ledger.Eligible, 0
	plan := ledger.Plan{ID: "current", Sequence: int64(history), DecisionMS: 10, ExpiresMS: 1000, Intents: []ledger.EligibleIntent{intent}}
	if err := store.SavePlan(ctx, plan); err != nil {
		b.Fatal(err)
	}
	order := ledger.OrderIntent{ID: "current", PlanID: plan.ID, Instrument: instrument, Side: ledger.Buy, Steps: 1, Observation: ledger.ExecutionObservation{Price: intentPrice("100"), AtMS: 10, ValidUntilMS: 1000}, Allocations: []ledger.FillAllocation{{ID: "active", IntentID: intent.ID, Strategy: "a", Lot: "active", Side: ledger.Buy, Kind: intent.Kind, Steps: 1}}}
	if err := store.PrepareOrder(ctx, order, 10); err != nil {
		b.Fatal(err)
	}
	snapshot, err := store.Snapshot(ctx)
	if err != nil || len(snapshot.Orders) != 1 {
		b.Fatal("invalid fixed-active-set fixture", snapshot, err)
	}
	return store, order.ID, snapshot.Checkpoint
}

func BenchmarkExecutionStoreRetainedHistory(b *testing.B) {
	for _, backend := range []string{"SQLite", "MemoryStore"} {
		for _, history := range []int{100, 10000} {
			b.Run(fmt.Sprintf("%s/history_%d", backend, history), func(b *testing.B) {
				store, orderID, checkpoint := benchmarkStore(b, backend, history)
				ctx := context.Background()
				b.Run("Order", func(b *testing.B) {
					b.ReportAllocs()
					for range b.N {
						if _, err := store.Order(ctx, orderID); err != nil {
							b.Fatal(err)
						}
					}
				})
				b.Run("LatestSequence", func(b *testing.B) {
					b.ReportAllocs()
					for range b.N {
						if _, err := store.LatestPlanSequence(ctx); err != nil {
							b.Fatal(err)
						}
					}
				})
				b.Run("ActiveSnapshot", func(b *testing.B) {
					b.ReportAllocs()
					for range b.N {
						if _, err := store.Snapshot(ctx); err != nil {
							b.Fatal(err)
						}
					}
				})
				b.Run("EventTail16", func(b *testing.B) {
					b.ReportAllocs()
					for range b.N {
						if _, err := store.EventsAfter(ctx, checkpoint-16, 16); err != nil {
							b.Fatal(err)
						}
					}
				})
				var nextAttempt int64
				b.Run("AttemptCommit", func(b *testing.B) {
					b.ReportAllocs()
					for range b.N {
						nextAttempt++
						err := store.Commit(ctx, func(tx *storepkg.StoreTxn) error {
							if err := tx.Repo.SetOrderAttempt(orderID, nextAttempt, "1"); err != nil {
								return err
							}
							return store.RecordOrderAttempt(tx, ledger.OrderAttempt{OrderID: orderID, Number: nextAttempt, Kind: ledger.SubmitAttempt, Generation: 1, AtMS: 11, Phase: ledger.AttemptStarted, Result: "Sending"})
						})
						if err != nil {
							b.Fatal(err)
						}
					}
				})
			})
		}
	}
}
