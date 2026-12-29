package venue

import (
	"context"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// A plain instrument (no rule set) is held by the simulated venue as a net position; a ledger event must move the
// venue's cash and position as it moves the account ledger's, or the account freezes on reconciliation.
func TestPaperBookEventsOnPlainInstrument(t *testing.T) {
	for _, tc := range []struct {
		name  string
		steps int64
	}{{"long", 7}, {"short", -7}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			inst := plainPerpetual()
			a, stop := durablePaperAccount(t, dir, true, inst)
			if _, err := a.target("a", inst, tc.steps, "100"); err != nil {
				t.Fatal(err)
			}
			at := int64(1709596800000)
			a.event(ledger.BookEvent{ID: ledger.FundingEventID(inst.ID, at), Kind: ledger.EventFunding, AtMS: at, Instrument: inst.ID,
				Rate: dnum.NewFromFloat(0.00010000137), Price: dnum.NewFromFloat(101.56789012)})
			venue, ledgerCash := venueLedgerCash(t, a)
			if !venue.Equal(ledgerCash) || venue.Equal(bd("10000")) {
				t.Fatalf("funding: venue %s, ledger %s", venue, ledgerCash)
			}
			// a split and a dividend restate the holding and pay cash on both sides too
			a.event(ledger.BookEvent{ID: "split", Kind: ledger.EventSplit, AtMS: at + 1, Instrument: inst.ID, Ratio: bd("2"), Price: bd("50")})
			a.event(ledger.BookEvent{ID: "dividend", Kind: ledger.EventDividend, AtMS: at + 2, PayAtMS: at + 3, Instrument: inst.ID, PerUnit: bd("1.5")})
			a.event(ledger.BookEvent{ID: "dividend-pay", Kind: ledger.EventDividendPay, AtMS: at + 3, Ref: "dividend"})
			venue, ledgerCash = venueLedgerCash(t, a)
			if !venue.Equal(ledgerCash) {
				t.Fatalf("dividend: venue %s, ledger %s", venue, ledgerCash)
			}
			snapshot, err := a.venue.Snapshot(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if snapshot.Positions[inst.ID] != 2*tc.steps {
				t.Fatalf("split: %+v", snapshot.Positions)
			}
			a.at += 10
			if err := a.borrow.Reconcile("after-funding", a.at); err != nil {
				t.Fatal(err)
			}
			stop()
			again, _ := durablePaperAccount(t, dir, false, inst)
			again.at = a.at + 10
			if err := again.borrow.Reconcile("restart", again.at); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func plainPerpetual() ledger.Instrument {
	i := ledgerInstrument()
	i.ID = "btc"
	return i
}
