//go:build !windows

package trader

import (
	"context"
	"testing"
	"time"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg"
)

func fvByExchangeID(t *testing.T, a *fvAccountRT, id string) ledger.StoredOrder {
	t.Helper()
	for _, o := range fvFrozenSnapshot(t, a).Orders {
		if o.ExchangeID == id {
			return o
		}
	}
	t.Fatalf("no order %s", id)
	return ledger.StoredOrder{}
}

func fvExitAlerts(t *testing.T, a *fvAccountRT) []store.ExitAlert {
	t.Helper()
	alerts, err := a.borrow.Service().AccountStore.LoadExitAlerts(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return alerts
}

// A take-profit order cancelled on the exchange while the robot was stopped is recorded for the operator.
func TestLiveFakeVenueOfflineExitCancelIsReported(t *testing.T) {
	w, rt, v, a0, exchangeID := restingTakeProfit(t)
	resting := fvByExchangeID(t, a0, exchangeID)
	rt.Stop()
	v.mu.Lock()
	v.quiet = true
	v.orders[resting.ExchangeID].Status = banexg.OdStatusCanceled
	v.mu.Unlock()
	nrt := w.start()
	t.Cleanup(nrt.Stop)
	a := nrt.account(fvAccCrypt)
	alerts := fvExitAlerts(t, a)
	if len(alerts) != 1 || alerts[0].Code != exacct.RejectVenueCanceled || alerts[0].OrderID != resting.Intent.ID {
		t.Fatalf("alerts %+v", alerts)
	}
	status, err := a.borrow.DashboardStatus(context.Background(), 0, 0)
	if err != nil || len(status.ExitAlerts) != 1 {
		t.Fatalf("dashboard status %+v %v", status.ExitAlerts, err)
	}
}

// The robot asked for the cancel, the venue confirmed it, and the process died before recording that: the durable
// cancel attempt keeps it from being taken for a cancel by somebody else.
func TestLiveFakeVenueOwnCancelAfterCrashIsNotExternal(t *testing.T) {
	_, rt, v, a, exchangeID := restingTakeProfit(t)
	resting := fvByExchangeID(t, a, exchangeID)
	st := a.borrow.Service().AccountStore
	ctx := context.Background()
	if err := st.Commit(ctx, func(tx *store.StoreTxn) error {
		return st.RecordOrderAttempt(tx, ledger.OrderAttempt{OrderID: resting.Intent.ID, Number: 2, Kind: ledger.CancelAttempt,
			Generation: 1, AtMS: 1, Phase: ledger.AttemptStarted, Result: "CancelPending"})
	}); err != nil {
		t.Fatal(err)
	}
	creates := len(v.createLog())
	v.manualCancel(resting.ExchangeID)
	fvEventually(t, "the order to end in the ledger", func() bool {
		o, err := st.Order(ctx, resting.Intent.ID)
		return err == nil && o.State == ledger.OrderCanceled
	})
	fvBar(rt, alignSym, "2030-03-06 11:00", 100, nil)
	time.Sleep(500 * time.Millisecond)
	if alerts := fvExitAlerts(t, a); len(alerts) != 0 {
		t.Fatalf("own cancel reported as external: %+v", alerts)
	}
	// the exit is still wanted, so it is placed again
	fvEventually(t, "the exit to be sent again", func() bool { return len(v.createLog()) > creates })
}
