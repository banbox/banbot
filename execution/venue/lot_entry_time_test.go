package venue

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
)


func TestLotEntryTimeReadsCommittedScopedTypedFills(t *testing.T) {
	for _, backend := range []string{"SQLite", "MemoryStore", "MemoryHistory"} {
		t.Run(backend, func(t *testing.T) {
			store, _, _, _ := testStore(t)
			ctx := context.Background()
			entries := []ledger.LedgerEntry{
				{EventID: "entry", Kind: "ExchangeFill", Strategy: "a", Lot: "lot", QuantityDelta: 2, AtMS: 20},
				{EventID: "fee", Kind: "FeeCorrection", Strategy: "a", Lot: "lot", AtMS: 90},
				{EventID: "exit", Kind: "ExchangeFill", Strategy: "a", Lot: "lot", QuantityDelta: -1, AtMS: 40},
				{EventID: "internal", Kind: "InternalFill", Strategy: "a", Lot: "lot", QuantityDelta: 1, AtMS: 30},
				{EventID: "foreign", Kind: "ExchangeFill", Strategy: "b", Lot: "lot", QuantityDelta: 1, AtMS: 99},
				{EventID: "genesis", Kind: "LegacyGenesis", Strategy: "a", Lot: "lot", QuantityDelta: 7, AtMS: 120},
				{EventID: "adjustment", Kind: "Reconciliation", Strategy: "a", Lot: "lot", QuantityDelta: -9, AtMS: 130},
			}
			for _, entry := range entries {
				if err := store.Commit(ctx, func(tx *storepkg.StoreTxn) error {
					if _, err := store.RecordEvent(tx, entry.EventID, entry.Kind, "{}"); err != nil {
						return err
					}
					return store.Ledger(tx, entry)
				}); err != nil {
					t.Fatal(err)
				}
			}
			for _, check := range []struct {
				strategy ledger.StrategyID
				side     ledger.OrderSide
				want     int64
				steps    int64
			}{{"a", ledger.Buy, 30, 3}, {"a", ledger.Sell, 40, 1}, {"b", ledger.Buy, 99, 1}, {"missing", ledger.Buy, 0, 0}} {
				got, err := store.LotEntryTime(ctx, check.strategy, "lot", check.side)
				if err != nil || got != check.want {
					t.Fatal(check, got, err)
				}
				steps, err := store.LotEntrySteps(ctx, check.strategy, "lot", check.side)
				if err != nil || steps != check.steps {
					t.Fatal("entry quantity included non-fill postings", check, steps, err)
				}
			}
			failure := errors.New("rollback")
			err := store.Atomically(ctx, func(scope context.Context) error {
				return store.Commit(scope, func(tx *storepkg.StoreTxn) error {
					entry := ledger.LedgerEntry{EventID: "rollback", Kind: "InternalFill", Strategy: "a", Lot: "lot", QuantityDelta: 1, AtMS: 100}
					if _, err := store.RecordEvent(tx, entry.EventID, entry.Kind, "{}"); err != nil {
						return err
					}
					if err := store.Ledger(tx, entry); err != nil {
						return err
					}
					return failure
				})
			})
			if !errors.Is(err, failure) {
				t.Fatal(err)
			}
			got, err := store.LotEntryTime(ctx, "a", "lot", ledger.Buy)
			if err != nil || got != 30 {
				t.Fatal("uncommitted posting leaked into entry clock", got, err)
			}
			if _, err := store.LotEntryTime(ctx, "a", "lot", ledger.OrderSide("invalid")); err == nil {
				t.Fatal("invalid entry side accepted")
			}
		})
	}
}


func TestLotEntryStepsRejectsOverflow(t *testing.T) {
	for _, backend := range []string{"SQLite", "MemoryStore", "MemoryHistory"} {
		t.Run(backend, func(t *testing.T) {
			store, _, _, _ := testStore(t)
			ctx := context.Background()
			for _, side := range []ledger.OrderSide{ledger.Buy, ledger.Sell} {
				for _, id := range []string{"one", "two"} {
					steps := int64(math.MaxInt64)
					if side == ledger.Sell {
						steps = -steps
					}
					entry := ledger.LedgerEntry{EventID: string(side) + id, Kind: "ExchangeFill", Strategy: "a", Lot: ledger.VirtualLotID(side), QuantityDelta: steps, AtMS: 10}
					if err := store.Commit(ctx, func(tx *storepkg.StoreTxn) error {
						if _, err := store.RecordEvent(tx, entry.EventID, entry.Kind, "{}"); err != nil {
							return err
						}
						return store.Ledger(tx, entry)
					}); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := store.LotEntrySteps(ctx, "a", ledger.VirtualLotID(side), side); err == nil {
					t.Fatal("entry quantity overflow silently accepted", side)
				}
			}
		})
	}
}
