package trader

import (
	"context"
	"testing"
)

// A freeze a robot raised about itself (its market data source or its hub connection failed) says nothing the venue
// snapshot can confirm or clear. The private report worker keeps running after it, and its next reconciliation
// lifts it when cash, positions and open orders match.
func TestLiveFakeVenueRobotFailureFreezeSurvivesReconcile(t *testing.T) {
	t.Skip("known gap: the periodic reconciliation lifts a freeze whose cause it cannot verify; " +
		"a freeze needs to record whether reconciliation may lift it")
	for _, reason := range []string{"factor-source-error", "time-series-source-error",
		"time-series-hub-facade-error", "time-series-environment-end-error"} {
		t.Run(reason, func(t *testing.T) {
			_, _, v, a := alignRig(t)
			if err := a.borrow.FreezeFailure(reason, 1); err != nil {
				t.Fatal(err)
			}
			reads := v.balanceReads.Load()
			fvEventually(t, "a reconciliation after the freeze", func() bool { return v.balanceReads.Load() > reads })
			// Snapshot runs on the account owner, after the reconciliation that is under way has committed
			snapshot, err := a.borrow.Snapshot(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if !snapshot.RiskFrozen {
				t.Fatal("the freeze was lifted by a routine reconciliation")
			}
		})
	}
}
