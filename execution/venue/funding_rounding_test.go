package venue

import (
	"context"
	"errors"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/market/rule"
)

// A funding charge is money: it is booked at the instrument's money scale, the same way the paper venue
// books it, so that the next reconciliation agrees to the last digit.
func TestFundingIsBookedAtTheMoneyScale(t *testing.T) {
	spec := rule.Spec{Symbol: "BTC/USDT:USDT", Asset: "crypto", Kind: rule.KindPerp, Base: "BTC", Quote: "USDT",
		Settle: "USDT", Multiplier: 1, QtyStep: 0.001, Tick: 0.1}
	inst := bookInstrument(t, "btc", "crypto", spec, 8, func(is *ledger.InstrumentSpec) { is.Calendar = "24x7" })
	a := ruleServiceIn(t, true, "USDT", nil, inst)
	for strategy, steps := range map[ledger.StrategyID]int64{"a": 7, "b": -3} {
		if _, err := a.target(strategy, inst, steps, "50000"); err != nil {
			t.Fatal(err)
		}
	}
	for n, rate := range []string{"0.000012345678", "-0.000098765431"} {
		at := int64(1709596800000 + n)
		a.event(ledger.BookEvent{ID: ledger.FundingEventID(inst.ID, at), Kind: ledger.EventFunding, Instrument: inst.ID, AtMS: at,
			Price: bd("49999.01234567"), Rate: bd(rate)})
		if err := a.borrow.Reconcile("after/"+rate, a.at+int64(n)+1); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := a.snapshot()
	for name, cash := range map[string]dnum.Dec{"account": snapshot.AccountSettledCash, "a": snapshot.SyntheticStrategyCash["a"], "b": snapshot.SyntheticStrategyCash["b"]} {
		if !cash.Equal(cash.Round(8)) {
			t.Fatalf("%s cash %s has more than 8 decimals", name, cash)
		}
	}
}

// A ledger an older build left with an unrounded modelled funding charge disagrees with its venue by less than
// a money unit. Reconciliation books that difference as a correction; any other difference still fails.
func TestReconcileRepairsUnroundedModelledFunding(t *testing.T) {
	ctx := context.Background()
	borrow, paper := strategyService(t, false)
	if err := borrow.RebalanceStrategy(strategyRequest("a", "enter", 10, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "lot", SignedSteps: -4}), 11); err != nil {
		t.Fatal(err)
	}
	store := borrow.Service().Store()
	exact := intentPrice("0.01827875824")
	legacy := func(id string, modelled bool) {
		t.Helper()
		body, err := ledger.Payload(storepkg.FundingSettlement{ID: id, Instrument: ledgerInstrument(), Mark: intentPrice("100"), Rate: intentPrice("0.01"), Modelled: modelled, AtMS: 20})
		if err != nil {
			t.Fatal(err)
		}
		applied, err := paper.ApplyFundingWith(ctx, func(ctx context.Context, delta *dnum.Dec) (bool, error) {
			*delta = exact.Round(8)
			return true, store.Commit(ctx, func(tx *storepkg.StoreTxn) error {
				if _, err := store.RecordEvent(tx, id, "Funding", body); err != nil {
					return err
				}
				if err := store.AddCash(tx, "a", exact); err != nil {
					return err
				}
				if err := store.Ledger(tx, ledger.LedgerEntry{EventID: id, Kind: "Funding", Strategy: "a", Lot: "lot", CashDelta: exact, AtMS: 20}); err != nil {
					return err
				}
				return store.CommitAccountEvent(tx, id, exact, nil)
			})
		})
		if err != nil || !applied {
			t.Fatal(applied, err)
		}
	}
	legacy("venue-amount", false) // an amount a venue reported is never adjusted
	// The account owner books any difference within a venue's own rounding (Store.RestatePaperRounding,
	// Store.RestateVenueRounding) before this; the store's own reconciliation is what is asserted here.
	reconcile := func(id string, atMS int64) error {
		venue, err := paper.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		_, err = store.Reconcile(ctx, storepkg.AccountReconciliation{ID: id, AccountCash: intentPrice(venue.Cash), Positions: venue.Positions, Buckets: venue.Buckets, AtMS: atMS})
		return err
	}
	if err := reconcile("first", 30); !errors.Is(err, storepkg.ErrReconciliationCashMismatch) {
		t.Fatalf("an unexplained difference must still fail: %v", err)
	}
	borrow2, paper2 := strategyService(t, false)
	borrow, paper, store = borrow2, paper2, borrow2.Service().Store()
	legacy("fund-1", true)
	legacy("fund-2", true)
	for _, id := range []string{"second", "third"} {
		if err := reconcile(id, 40); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := borrow.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	venue, err := paper.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !snapshot.AccountSettledCash.Equal(intentPrice(venue.Cash)) || snapshot.RiskFrozen {
		t.Fatalf("account %s venue %s frozen %v", snapshot.AccountSettledCash, venue.Cash, snapshot.RiskFrozen)
	}
}
