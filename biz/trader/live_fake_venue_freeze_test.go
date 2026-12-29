package trader

import (
	"context"
	"slices"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

// A freeze a robot raised about itself (its market data source or its hub connection failed) says nothing the venue
// snapshot can confirm or clear. The private report worker keeps running after it, and its next reconciliation
// keeps the account frozen although cash, positions and open orders match.
func TestLiveFakeVenueRobotFailureFreezeSurvivesReconcile(t *testing.T) {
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

// fvProjectedEntry waits until the robot itself knows its position, so a following exit finds it.
func fvProjectedEntry(t *testing.T, rt *fvRuntime, a *fvAccountRT) {
	t.Helper()
	fvEventually(t, "the projected entry", func() bool {
		_ = a.mgr.Poll(false)
		ods := fvOpenOrders(rt, fvAccCrypt)
		return len(ods) == 1 && ods[0].Status == ormo.InOutStatusFullEnter
	})
}

// An exit asked for under a sticky freeze behaves as under any other persisting freeze: nothing is sent while the
// account is frozen, and the robot's exit goes out after the lift.
func TestLiveFakeVenueStickyFreezeHoldsExitsLikeAnyFreeze(t *testing.T) {
	for _, sticky := range []bool{true, false} {
		name := map[bool]string{true: "sticky", false: "cash-mismatch"}[sticky]
		t.Run(name, func(t *testing.T) {
			_, rt, v, a := alignRig(t)
			fvProjectedEntry(t, rt, a)
			creates := len(v.createLog())
			reason := "time-series-source-error"
			if !sticky {
				v.mu.Lock()
				v.cash -= 25
				v.mu.Unlock()
				reason = "private-report/x"
			}
			if err := a.borrow.FreezeFailure(reason, 1); err != nil {
				t.Fatal(err)
			}
			reads := v.balanceReads.Load()
			fvEventually(t, "a reconciliation after the freeze", func() bool { return v.balanceReads.Load() > reads })

			fvBar(rt, alignSym, "2030-03-06 10:00", 100, fvExitRate(t, "all", 1))
			if !fvFrozenSnapshot(t, a).RiskFrozen || len(v.createLog()) != creates {
				t.Fatalf("orders sent while frozen: %d", len(v.createLog())-creates)
			}
			if !sticky {
				v.mu.Lock()
				v.cash += 25
				v.mu.Unlock()
			}
			if err := a.borrow.Unfreeze(context.Background(), "admin"); err != nil {
				t.Fatal(err)
			}
			fvEventually(t, "the exit asked for while frozen", func() bool { return v.position(alignSym) == 0 })
		})
	}
}

// Under a sticky freeze a resting venue order can still be cancelled, what the venue fills is still booked and the
// report worker keeps running.
func TestLiveFakeVenueStickyFreezeKeepsReconciling(t *testing.T) {
	for _, act := range []string{"fill", "cancel"} {
		t.Run(act, func(t *testing.T) {
			w, rt, v, a := alignRig(t, ledger.OrderPolicy{Mode: ledger.ExchangeFirst})
			w.setPrice(alignSym, 100)
			fvProjectedEntry(t, rt, a)
			v.onceMode(fvRest)
			fvBar(rt, alignSym, "2030-03-06 10:00", 100, func(job *strat.StratJob) {
				if err := engine.Of(job).SubmitExit(&strat.ExitReq{Tag: "tp", Limit: 120, OrderType: core.OrderTypeLimit}); err != nil {
					t.Error(err)
				}
			})
			var resting ledger.StoredOrder
			fvEventually(t, "the resting exit", func() bool {
				for _, o := range fvFrozenSnapshot(t, a).Orders {
					if o.State == ledger.OrderAcknowledged {
						resting = o
						return true
					}
				}
				return false
			})
			fvReady(t, a)
			if err := a.borrow.FreezeFailure("factor-source-error", 1); err != nil {
				t.Fatal(err)
			}
			reads := v.balanceReads.Load()
			fvEventually(t, "a reconciliation after the freeze", func() bool { return v.balanceReads.Load() > reads })
			if act == "fill" {
				if !v.FillResting(resting.ClientID) {
					t.Fatal("no resting exit")
				}
				fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool {
					return len(s.ActualPositions) == 0 || s.ActualPositions[0].SignedSteps == 0
				})
			} else {
				if err := a.borrow.Cancel(resting.Intent.ID, w.nowMS()); err != nil {
					t.Fatalf("cancel while frozen: %v", err)
				}
				fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool {
					return !slices.ContainsFunc(s.Orders, func(o ledger.StoredOrder) bool { return !fvTerminal(o.State) })
				})
			}
			if !fvFrozenSnapshot(t, a).RiskFrozen {
				t.Fatal("the freeze was lifted")
			}
			reports, err := a.borrow.ReportErrors()
			if err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-reports:
				t.Fatalf("the report worker failed: %v", err)
			default:
			}
		})
	}
}
