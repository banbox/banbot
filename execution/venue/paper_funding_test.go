package venue

import (
	"context"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
)


func TestPaperFundingFrozenFactsAndCash(t *testing.T) {
	for _, backend := range []string{"SQLite", "MemoryStore", "MemoryHistory"} {
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			borrow, paper := strategyService(t, backend != "SQLite")
			if err := borrow.RebalanceStrategy(strategyRequest("a", "enter-funding", 10, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "first", SignedSteps: 10}), 11); err != nil {
				t.Fatal(err)
			}
			event := account.PaperFundingObservation{ID: "paper-funding", Instrument: ledgerInstrument(), Mark: intentPrice("100"), Rate: intentPrice("0.01"), AtMS: 12, AvailableAt: 12}
			before, _ := borrow.Snapshot(ctx)
			venueBefore, _ := paper.Snapshot(ctx)
			if applied, err := borrow.ApplyPaperFunding(ctx, event, 12); err != nil || !applied {
				t.Fatal(applied, err)
			}
			after, _ := borrow.Snapshot(ctx)
			venueAfter, _ := paper.Snapshot(ctx)
			delta := event.Instrument.Notional(10, event.Mark).Mul(event.Rate).Neg().Round(event.Instrument.MoneyScale)
			if !after.AccountSettledCash.Sub(before.AccountSettledCash).Equal(delta) {
				t.Fatal("account funding mismatch")
			}
			if !after.SyntheticStrategyCash["a"].Sub(before.SyntheticStrategyCash["a"]).Equal(delta) {
				t.Fatal("strategy funding attribution mismatch")
			}
			if !intentPrice(venueAfter.Cash).Sub(intentPrice(venueBefore.Cash)).Equal(delta) {
				t.Fatal("venue funding mismatch")
			}
			if err := borrow.RebalanceStrategy(strategyRequest("a", "reduce-funding", 20, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "first", SignedSteps: 5}), 21); err != nil {
				t.Fatal(err)
			}
			frozen, _ := borrow.Snapshot(ctx)
			frozenVenue, _ := paper.Snapshot(ctx)
			if applied, err := borrow.ApplyPaperFunding(ctx, event, 12); err != nil || applied {
				t.Fatal("changed lots altered replay", applied, err)
			}
			mutations := []func(*account.PaperFundingObservation){func(e *account.PaperFundingObservation) { e.Rate = intentPrice("0.02") }, func(e *account.PaperFundingObservation) { e.Mark = intentPrice("101") }, func(e *account.PaperFundingObservation) { e.Instrument.Version = "v2" }, func(e *account.PaperFundingObservation) { e.AtMS = 13; e.AvailableAt = 13 }}
			for _, change := range mutations {
				other := event
				change(&other)
				if _, err := borrow.ApplyPaperFunding(ctx, other, other.AtMS); err == nil {
					t.Fatal("changed source identity accepted")
				}
			}
			if _, err := borrow.ApplyPaperFunding(ctx, event, 22); err == nil {
				t.Fatal("late observation accepted")
			}
			final, _ := borrow.Snapshot(ctx)
			finalVenue, _ := paper.Snapshot(ctx)
			a, _ := ledger.Payload(frozen)
			b, _ := ledger.Payload(final)
			if a != b || frozenVenue.Cash != finalVenue.Cash {
				t.Fatal("replay/rejection mutated account")
			}
			if backend == "MemoryHistory" {
				store := borrow.Service().Store()
				if _, hot := store.Memory.Records[storepkg.RecordsEvent][storepkg.MemoryKey{Account: store.AccountID, First: event.ID}]; hot {
					t.Fatal("settled funding fact retained in hot memory")
				}
				stats, err := borrow.Service().Store().MemoryHistoryStats(ctx)
				if err != nil || stats.ColdRecords == 0 {
					t.Fatal("funding did not enter cold history", stats, err)
				}
				page, err := borrow.Service().Store().EventsAfter(ctx, 0, 100)
				if err != nil {
					t.Fatal(err)
				}
				found := false
				for _, committed := range page {
					if committed.ID == event.ID {
						found = true
						if committed.Kind != "PaperFunding" || len(committed.Ledger) != 1 || committed.Ledger[0].Kind != string(ledger.Funding) || !committed.Ledger[0].CashDelta.Equal(delta) {
							t.Fatal("cold projection lost funding", committed)
						}
					}
				}
				if !found {
					t.Fatal("funding fact lost")
				}
			}
		})
	}
}


func TestPaperFundingArchiveFailureRollsBackVenueAndAccount(t *testing.T) {
	t.Run("MemoryHistory", func(t *testing.T) {
		ctx := context.Background()
		borrow, paper := strategyService(t, true)
		store := borrow.Service().Store()
		if err := borrow.RebalanceStrategy(strategyRequest("a", "enter-before-failure", 10, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "first", SignedSteps: 10}), 11); err != nil {
			t.Fatal(err)
		}
		before, _ := borrow.Snapshot(ctx)
		venueBefore, _ := paper.Snapshot(ctx)
		if _, err := store.Memory.History.Db.Exec(`CREATE TRIGGER reject_paper_funding BEFORE INSERT ON history_record WHEN NEW.id='rejected-funding' BEGIN SELECT RAISE(ABORT,'archive failure'); END`); err != nil {
			t.Fatal(err)
		}
		e := account.PaperFundingObservation{ID: "rejected-funding", Instrument: ledgerInstrument(), Mark: intentPrice("100"), Rate: intentPrice("0.01"), AtMS: 12, AvailableAt: 12}
		if applied, err := borrow.ApplyPaperFunding(ctx, e, 12); err == nil || applied {
			t.Fatal("archive failure applied", applied, err)
		}
		after, _ := borrow.Snapshot(ctx)
		venueAfter, _ := paper.Snapshot(ctx)
		a, _ := ledger.Payload(before)
		b, _ := ledger.Payload(after)
		if a != b || venueBefore.Cash != venueAfter.Cash {
			t.Fatal("failed commit mutated cash")
		}
		if _, err := store.Memory.History.Db.Exec(`DROP TRIGGER reject_paper_funding`); err != nil {
			t.Fatal(err)
		}
		if applied, err := borrow.ApplyPaperFunding(ctx, e, 12); err != nil || !applied {
			t.Fatal("failed event could not retry", applied, err)
		}
	})
}


func TestPaperFundingRejectsUnassignedExposure(t *testing.T) {
	for _, external := range []bool{false, true} {
		t.Run(map[bool]string{false: "unassigned", true: "external"}[external], func(t *testing.T) {
			ctx := context.Background()
			borrow, paper := strategyService(t, true)
			store := borrow.Service().Store()
			if external {
				if _, err := store.ApplyExternalPosition(ctx, storepkg.ExternalPositionEvent{ID: "manual-position", Kind: ledger.ExternalCashChange, Instrument: ledgerInstrument(), Side: ledger.Buy, Steps: 2, Price: intentPrice("100"), AtMS: 11}); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := store.Commit(ctx, func(tx *storepkg.StoreTxn) error {
					return store.WriteActual(tx, ledger.VirtualLot{Instrument: ledgerInstrument(), SignedSteps: 2})
				}); err != nil {
					t.Fatal(err)
				}
			}
			before, _ := borrow.Snapshot(ctx)
			venueBefore, _ := paper.Snapshot(ctx)
			e := account.PaperFundingObservation{ID: "unassigned-funding", Instrument: ledgerInstrument(), Mark: intentPrice("100"), Rate: intentPrice("0.01"), AtMS: 12, AvailableAt: 12}
			if applied, err := borrow.ApplyPaperFunding(ctx, e, 12); err == nil || applied {
				t.Fatal("unattributed exposure charged", applied, err)
			}
			after, _ := borrow.Snapshot(ctx)
			venueAfter, _ := paper.Snapshot(ctx)
			a, _ := ledger.Payload(before)
			b, _ := ledger.Payload(after)
			if a != b || venueBefore.Cash != venueAfter.Cash {
				t.Fatal("rejected funding mutated cash")
			}
		})
	}
}
