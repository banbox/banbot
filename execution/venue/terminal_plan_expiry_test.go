package venue

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

func TestTerminalSettlementPlanAndIntentExpiry(t *testing.T) {
	for _, backend := range []string{"SQLite", "MemoryStore"} {
		for _, tc := range []struct {
			name       string
			at, expiry int64
			orderState ledger.RealOrderState
			wantBlock  string
		}{
			{"canceled-before-plan-expiry", 999, 0, ledger.OrderCanceled, "pending terminal intent"},
			{"canceled-at-plan-expiry", 1000, 0, ledger.OrderCanceled, ""},
			{"canceled-after-plan-expiry", 1001, 0, ledger.OrderCanceled, ""},
			{"intent-before-expiry", 29, 30, ledger.OrderCanceled, "pending terminal intent"},
			{"intent-at-expiry", 30, 30, ledger.OrderCanceled, ""},
			{"unknown-after-plan-expiry", 1001, 0, ledger.OrderUnknown, "pending or uncertain"},
			{"sending-after-plan-expiry", 1001, 0, ledger.OrderSending, "pending or uncertain"},
			{"cancel-pending-after-plan-expiry", 1001, 0, ledger.OrderCancelPending, "pending or uncertain"},
		} {
			t.Run(backend+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				key := testIntent(ledger.Buy).Account
				var s *store.Store
				var err error
				if backend == "SQLite" {
					s, err = store.OpenStoreWithLeaseDir(filepath.Join(t.TempDir(), "ledger.db"), key, t.TempDir())
				} else {
					s, err = store.NewMemoryStore(key)
				}
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { s.Close() })
				intent := ledger.EligibleIntent{ID: "terminal-intent", Account: key, Strategy: "a", Lot: "lot-a", Instrument: "BTC", Kind: ledger.EntryIntent, Side: ledger.Buy, QuantitySteps: 1, State: ledger.Eligible, Conditions: ledger.IntentConditions{ExpiresAtMS: tc.expiry}}
				plan := ledger.Plan{ID: "terminal-plan", Sequence: 1, DecisionMS: 10, ExpiresMS: 1000, Intents: []ledger.EligibleIntent{intent}}
				if err := s.SavePlan(ctx, plan); err != nil {
					t.Fatal(err)
				}
				order := ledger.OrderIntent{ID: "terminal-order", PlanID: plan.ID, Instrument: ledgerInstrument(), Side: ledger.Buy, Steps: 1, Observation: ledger.ExecutionObservation{Price: intentPrice("100"), AtMS: 10, ValidUntilMS: 1000}, Allocations: []ledger.FillAllocation{{ID: "a", IntentID: intent.ID, Strategy: intent.Strategy, Lot: intent.Lot, Side: ledger.Buy, Kind: ledger.EntryIntent, Steps: 1}}}
				if err := s.PrepareOrder(ctx, order, 10); err != nil {
					t.Fatal(err)
				}
				// Exercise the durable order guard independently of intent expiry.
				// A canceled prepared order leaves its intent available for replanning.
				if err := s.Commit(ctx, func(tx *store.StoreTxn) error { return s.SetOrderState(tx, order.ID, tc.orderState) }); err != nil {
					t.Fatal(err)
				}
				event := store.TerminalSettlement{Source: "terminal", SourceVersion: "v1", Instrument: ledgerInstrument(), CashValue: intentPrice("0"), EventMS: 20, PublishedMS: 21, ReceivedMS: 22, AtMS: tc.at}
				applied, err := s.ApplyTerminalSettlement(ctx, event)
				if tc.wantBlock == "" {
					if err != nil || !applied {
						t.Fatalf("expired intent still blocks settlement: applied=%v err=%v", applied, err)
					}
				} else if err == nil || applied || !strings.Contains(err.Error(), tc.wantBlock) {
					t.Fatalf("want %q guard: applied=%v err=%v", tc.wantBlock, applied, err)
				}
				settled, err := s.TerminalSettled(ctx, event.Instrument)
				if err != nil || settled != applied {
					t.Fatalf("settlement marker disagrees with transaction: settled=%v applied=%v err=%v", settled, applied, err)
				}
			})
		}
	}
}
