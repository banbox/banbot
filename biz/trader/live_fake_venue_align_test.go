package trader

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg"
)

const alignSym = "BTC/USDT:USDT"

// manual is an order the user places by hand on the venue: it fills at the venue price (rest keeps it open), the
// venue books pnl and fee into its cash and the private stream reports it, as for any fill of the account.
func (v *fvVenue) manual(symbol, side string, amount, pnl, fee float64, rest bool) *banexg.Order {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.seq++
	od := &banexg.Order{ID: fmt.Sprintf("%s-manual-%d", v.id, v.seq), ClientOrderID: fmt.Sprintf("web-%d", v.seq), Symbol: symbol, Type: "market", Side: side,
		Amount: amount, Status: banexg.OdStatusOpen, Timestamp: v.nowMS(), LastUpdateTimestamp: v.nowMS()}
	v.orders[od.ID], v.byClient[od.ClientOrderID] = od, od
	if rest {
		return od
	}
	v.fillLocked(od)
	od.Fee = &banexg.Fee{Currency: v.currency, Cost: fee}
	od.Trades = []*banexg.Trade{{ID: od.ID + "-t", Order: od.ID, Symbol: symbol, Side: side, Amount: amount, Price: v.prices[symbol],
		Cost: amount * v.prices[symbol], Timestamp: v.nowMS(), Fee: &banexg.Fee{Currency: v.currency, Cost: fee}}}
	v.cash += pnl - fee
	return od
}

// alignRig is a robot holding one BTC long opened at 100, and the price then at 90.
func alignRig(t *testing.T, policy ...ledger.OrderPolicy) (*fvWorld, *fvRuntime, *fvVenue, *fvAccountRT) {
	t.Helper()
	return alignRigReports(t, true, policy...)
}

// alignRigReports is alignRig with or without the accounts' private report workers. Without them nothing
// reconciles an account unless the test does.
func alignRigReports(t *testing.T, reports bool, policy ...ledger.OrderPolicy) (*fvWorld, *fvRuntime, *fvVenue, *fvAccountRT) {
	t.Helper()
	w := newFVWorld(t, fvSpecs())
	w.manualRecovery = !reports
	w.setPrice(alignSym, 100)
	if len(policy) > 0 {
		w.policy = policy[0]
	}
	rt := w.start()
	t.Cleanup(rt.Stop)
	v := w.venues["fv-crypto"]
	a := rt.account(fvAccCrypt)
	fvBar(rt, alignSym, "2030-03-06 08:00", 100, nil)
	fvBar(rt, alignSym, "2030-03-06 09:00", 100, fvOpenLong(t, "btc", 1))
	filled := func(s ledger.AccountSnapshot) bool {
		return len(s.ActualPositions) == 1 && s.ActualPositions[0].SignedSteps == 10
	}
	if reports {
		fvEventually(t, "the filled entry", func() bool { return filled(fvFrozenSnapshot(t, a)) })
		fvEventually(t, "the entry reports", v.reportsSettled)
	} else {
		fvEventually(t, "the entry at the venue", func() bool { return v.position(alignSym) != 0 })
		fvWaitSnapshot(t, a, filled)
		if err := a.borrow.Reconcile("align", w.nowMS()); err != nil {
			t.Fatal(err)
		}
	}
	fvReady(t, a)
	w.setPrice(alignSym, 90)
	return w, rt, v, a
}

// fvReady waits until the account finished reconciling whatever it last saw.
func fvReady(t *testing.T, a *fvAccountRT) {
	t.Helper()
	fvEventually(t, "the account to be ready", func() bool {
		ready := false
		_ = a.borrow.WithState(func(s *exacct.SharedAccount) error { ready = s.Reconciled(); return nil })
		return ready
	})
}

func fvFrozen(t *testing.T, a *fvAccountRT) ledger.AccountSnapshot {
	t.Helper()
	fvEventually(t, "the account to freeze", func() bool {
		s, err := a.borrow.Snapshot(context.Background())
		return err == nil && s.RiskFrozen
	})
	s, err := a.borrow.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func fvFreezeReason(t *testing.T, a *fvAccountRT) string {
	t.Helper()
	rec, err := a.service.Store().LoadRiskFreeze(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return rec.Source + ": " + rec.Reason
}

func alignNear(a, b float64) bool { return math.Abs(a-b) < 1e-8 }

func TestLiveFakeVenueAlignManualClose(t *testing.T) {
	for _, amount := range []float64{1, 0.4} {
		t.Run(fmt.Sprint(amount), func(t *testing.T) {
			_, rt, v, a := alignRig(t)
			before := fvFrozenSnapshot(t, a)
			manual := v.manual(alignSym, banexg.OdSideSell, amount, -10*amount, 0.04, false)
			time.Sleep(20 * time.Millisecond) // the alignment happens later than the fill
			frozen := fvFrozen(t, a)
			if reason := fvFreezeReason(t, a); !strings.Contains(reason, "reduced the robot's position") || !strings.Contains(reason, alignSym) {
				t.Fatalf("reason %q", reason)
			}
			if frozen.ActualPositions[0].SignedSteps != 10 || !frozen.AccountSettledCash.Equal(before.AccountSettledCash) {
				t.Fatalf("a freeze must not move the ledger: %+v", frozen)
			}
			if err := a.borrow.Unfreeze(context.Background(), "admin"); err == nil || !strings.Contains(err.Error(), "mismatch") {
				t.Fatalf("unfreeze: %v", err)
			}
			preview, err := a.borrow.PreviewAlignment(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if len(preview.Blockers) != 0 || len(preview.Orders) != 1 || len(preview.Lots) != 1 || preview.Applied ||
				preview.Lots[0].Before != "1" || preview.Lots[0].After != fmt.Sprint(1-amount) || preview.Lots[0].Price != "90" {
				t.Fatalf("preview %+v", preview)
			}
			snap, _ := a.borrow.Snapshot(context.Background())
			if !snap.RiskFrozen || snap.ActualPositions[0].SignedSteps != 10 {
				t.Fatalf("a preview wrote: %+v", snap)
			}
			stale, err := a.borrow.ApplyAlignment(context.Background(), "not-the-preview", "admin")
			if err != nil || stale.Applied || len(stale.Blockers) == 0 {
				t.Fatalf("stale digest: %+v %v", stale, err)
			}
			done, err := a.borrow.ApplyAlignment(context.Background(), preview.Digest, "admin")
			if err != nil || !done.Applied {
				t.Fatalf("apply: %+v %v", done, err)
			}
			after, _ := a.borrow.Snapshot(context.Background())
			left := int64(math.Round((1 - amount) * 10))
			wantCash := 100_000 - 10*amount - 0.04
			if after.RiskFrozen || len(after.ActualPositions) != 1 || after.ActualPositions[0].SignedSteps != left || len(after.Lots) != int(min(left, 1)) ||
				!alignNear(after.AccountSettledCash.InexactFloat64(), wantCash) || !alignNear(after.SyntheticStrategyCash["ts"].InexactFloat64(), wantCash) ||
				!alignNear(after.UnassignedCash.InexactFloat64(), 0) || !after.PnLReclassification.IsZero() {
				t.Fatalf("after %+v\nfreeze %s", after, fvFreezeReason(t, a))
			}
			// the robot hears of the exit, at the external price, with the third-party tag
			fvEventually(t, "the projected exit", func() bool {
				_ = a.mgr.Poll(false)
				ods := fvOpenOrders(rt, fvAccCrypt)
				if amount == 1 {
					return len(ods) == 1 && ods[0].Status == ormo.InOutStatusFullExit
				}
				return len(ods) == 1 && ods[0].Exit != nil && alignNear(ods[0].Exit.Filled, amount)
			})
			od := fvOpenOrders(rt, fvAccCrypt)[0]
			if od.Exit == nil || !alignNear(od.Exit.Average, 90) || !alignNear(od.Exit.Fee, 0.04) || amount == 1 && od.ExitTag != core.ExitTagThird {
				t.Fatalf("order %+v exit %+v", od.IOrder, od.Exit)
			}
			// the order detail names the exchange orders and the fee currency
			if !strings.HasPrefix(od.Enter.OrderID, "fv-crypto-") || od.Exit.FeeType != "USDT" {
				t.Fatalf("venue facts: enter %+v exit %+v", od.Enter, od.Exit)
			}
			// the exit is dated and identified by the external fill, not by the alignment
			if od.Exit.OrderID != manual.ID || od.Exit.UpdateAt != manual.Trades[0].Timestamp || amount == 1 && od.ExitAt != manual.Trades[0].Timestamp {
				t.Fatalf("external exit: id %s want %s, at %d/%d want %d", od.Exit.OrderID, manual.ID, od.Exit.UpdateAt, od.ExitAt, manual.Trades[0].Timestamp)
			}
			// the account trades again and the closed quantity is not bought back
			fvReady(t, a)
			creates := len(v.createLog())
			fvBar(rt, alignSym, "2030-03-06 10:00", 90, nil)
			fvBar(rt, alignSym, "2030-03-06 11:00", 90, nil)
			time.Sleep(300 * time.Millisecond)
			if n := len(v.createLog()); n != creates || !alignNear(v.position(alignSym), 1-amount) {
				t.Fatalf("after aligning the robot sent %d orders; venue holds %v", n-creates, v.position(alignSym))
			}
		})
	}
}

func fvFrozenSnapshot(t *testing.T, a *fvAccountRT) ledger.AccountSnapshot {
	t.Helper()
	s, err := a.borrow.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Variants that must end with a clear refusal and an untouched, still frozen ledger.
func TestLiveFakeVenueAlignRefusesWhatOnlyTheUserCanDecide(t *testing.T) {
	cases := []struct {
		name, want string
		act        func(v *fvVenue)
	}{
		{"external addition", "does not only close", func(v *fvVenue) { v.manual(alignSym, banexg.OdSideBuy, 0.5, 0, 0, false) }},
		{"reversal", "does not only close", func(v *fvVenue) { v.manual(alignSym, banexg.OdSideSell, 2, -10, 0, false) }},
		{"resting external order", "open orders not placed by the robot", func(v *fvVenue) { v.manual(alignSym, banexg.OdSideSell, 1, 0, 0, true) }},
		{"withdrawal", "cash still differs", func(v *fvVenue) {
			v.mu.Lock()
			v.cash -= 25
			v.mu.Unlock()
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, _, v, a := alignRig(t)
			c.act(v)
			if c.name == "resting external order" || c.name == "withdrawal" {
				// no fill is reported for these: the periodic reconciliation finds them, forced here
				if err := a.borrow.FreezeFailureWithCause("test-reconcile", errors.New("mismatch"), 1); err != nil {
					t.Fatal(err)
				}
			}
			before := fvFrozen(t, a)
			preview, err := a.borrow.PreviewAlignment(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(strings.Join(preview.Blockers, ";"), c.want) {
				t.Fatalf("blockers %q", preview.Blockers)
			}
			done, err := a.borrow.ApplyAlignment(context.Background(), preview.Digest, "admin")
			if err != nil || done.Applied {
				t.Fatalf("apply: %+v %v", done, err)
			}
			after := fvFrozenSnapshot(t, a)
			if !after.RiskFrozen || !after.AccountSettledCash.Equal(before.AccountSettledCash) || after.ActualPositions[0].SignedSteps != 10 || len(after.ExternalPositions) != len(before.ExternalPositions) {
				t.Fatalf("a refused alignment wrote: %+v", after)
			}
		})
	}
}

// After the user undid the unexplained part on the venue, the same alignment goes through.
func TestLiveFakeVenueAlignAfterTheUserRestoredTheExtraPosition(t *testing.T) {
	_, _, v, a := alignRig(t)
	v.manual(alignSym, banexg.OdSideSell, 2, -10, 0, false) // closes the robot's long and opens a short
	fvFrozen(t, a)
	v.manual(alignSym, banexg.OdSideBuy, 1, 0, 0, false)
	preview, err := a.borrow.PreviewAlignment(context.Background())
	if err != nil || len(preview.Blockers) != 0 || len(preview.Orders) != 2 {
		t.Fatalf("preview %+v %v", preview, err)
	}
	done, err := a.borrow.ApplyAlignment(context.Background(), preview.Digest, "admin")
	if err != nil || !done.Applied {
		t.Fatalf("apply: %+v %v", done, err)
	}
	after := fvFrozenSnapshot(t, a)
	if after.RiskFrozen || len(after.Lots) != 0 || !after.PnLReclassification.IsZero() ||
		!alignNear(after.SyntheticStrategyCash["ts"].Add(after.UnassignedCash).InexactFloat64(), after.AccountSettledCash.InexactFloat64()) {
		t.Fatalf("after %+v\nfreeze %s", after, fvFreezeReason(t, a))
	}
}

// A close made while the robot was stopped sends no report: the restart finds the difference, starts frozen, and
// the alignment reads the order from the venue's history.
func TestLiveFakeVenueAlignAfterAnOfflineClose(t *testing.T) {
	w, rt, v, _ := alignRig(t)
	rt.Stop()
	v.quiet = true
	v.manual(alignSym, banexg.OdSideSell, 1, -10, 0.04, false)
	w.frozenStart = true
	nrt := w.start()
	t.Cleanup(nrt.Stop)
	a := nrt.account(fvAccCrypt)
	if reason := fvFreezeReason(t, a); !strings.Contains(reason, "position mismatch") && !strings.Contains(reason, "cash mismatch") {
		t.Fatalf("reason %q", reason)
	}
	preview, err := a.borrow.PreviewAlignment(context.Background())
	if err != nil || len(preview.Blockers) != 0 || len(preview.Orders) != 1 || len(preview.Lots) != 1 {
		t.Fatalf("preview %+v %v", preview, err)
	}
	done, err := a.borrow.ApplyAlignment(context.Background(), preview.Digest, "admin")
	if err != nil || !done.Applied {
		t.Fatalf("apply %+v %v", done, err)
	}
	fvEventually(t, "the projected exit", func() bool {
		_ = a.mgr.Poll(false)
		ods := fvOpenOrders(nrt, fvAccCrypt)
		return len(ods) == 0 || ods[0].Status == ormo.InOutStatusFullExit
	})
	if after := fvFrozenSnapshot(t, a); after.RiskFrozen || len(after.Lots) != 0 {
		t.Fatalf("after %+v", after)
	}
}

func fvTerminal(state ledger.RealOrderState) bool {
	return state == ledger.OrderFilled || state == ledger.OrderCanceled || state == ledger.OrderRejected
}

// A resting take-profit limit of the robot is working when the position is closed by hand: it is cancelled with the
// alignment and neither comes back nor opens a position.
func TestLiveFakeVenueAlignCancelsTheRobotsWorkingOrders(t *testing.T) {
	w, rt, v, a := alignRig(t, ledger.OrderPolicy{Mode: ledger.ExchangeFirst})
	w.setPrice(alignSym, 100)
	fvEventually(t, "the projected entry", func() bool {
		_ = a.mgr.Poll(false)
		ods := fvOpenOrders(rt, fvAccCrypt)
		return len(ods) == 1 && ods[0].Status == ormo.InOutStatusFullEnter
	})
	v.onceMode(fvRest)
	fvBar(rt, alignSym, "2030-03-06 10:00", 100, func(job *strat.StratJob) {
		if err := engine.Of(job).SubmitExit(&strat.ExitReq{Tag: "tp", Limit: 120, OrderType: core.OrderTypeLimit}); err != nil {
			t.Fatal(err.Short())
		}
	})
	working := func() int {
		n := 0
		for _, o := range fvFrozenSnapshot(t, a).Orders {
			if !fvTerminal(o.State) {
				n++
			}
		}
		return n
	}
	deadline := time.Now().Add(5 * time.Second)
	for working() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if working() == 0 {
		t.Fatalf("no resting order: %+v creates %v", fvFrozenSnapshot(t, a), v.createLog())
	}
	v.manual(alignSym, banexg.OdSideSell, 1, 0, 0.04, false)
	fvFrozen(t, a)
	preview, err := a.borrow.PreviewAlignment(context.Background())
	if err != nil || len(preview.Blockers) != 0 || len(preview.CancelOrders) != 1 || len(preview.Lots) != 1 {
		t.Fatalf("preview %+v %v", preview, err)
	}
	done, err := a.borrow.ApplyAlignment(context.Background(), preview.Digest, "admin")
	if err == nil && !done.Applied {
		// cancelling moved the facts: confirm the new preview
		preview, err = a.borrow.PreviewAlignment(context.Background())
		if err == nil {
			done, err = a.borrow.ApplyAlignment(context.Background(), preview.Digest, "admin")
		}
	}
	if err != nil || !done.Applied {
		t.Fatalf("apply %+v %v", done, err)
	}
	creates := len(v.createLog())
	fvBar(rt, alignSym, "2030-03-06 11:00", 100, nil)
	time.Sleep(300 * time.Millisecond)
	fvReady(t, a)
	after := fvFrozenSnapshot(t, a)
	if after.RiskFrozen || len(after.Lots) != 0 || len(v.createLog()) != creates {
		t.Fatalf("after %+v creates %v", after, v.createLog())
	}
	for _, o := range after.Orders {
		if !fvTerminal(o.State) {
			t.Fatalf("still working: %+v", o)
		}
	}
}

// manualCancel cancels a resting order on the venue itself, as its website does, and sends the private report.
func (v *fvVenue) manualCancel(id string) {
	v.mu.Lock()
	od := v.orders[id]
	od.Status, od.LastUpdateTimestamp = banexg.OdStatusCanceled, v.nowMS()
	v.reportsOwed++
	report := &banexg.MyTrade{Trade: banexg.Trade{Symbol: od.Symbol, Order: od.ID, Side: od.Side, Timestamp: v.nowMS()}, ClientID: od.ClientOrderID, State: banexg.OdStatusCanceled}
	v.mu.Unlock()
	v.trades <- report
}

// An order cancelled on the exchange stays cancelled: its entry or exit ends instead of being placed again.
func TestLiveFakeVenueExternalCancelIsNotReplaced(t *testing.T) {
	for _, name := range []string{"entry", "exit"} {
		t.Run(name, func(t *testing.T) {
			var w *fvWorld
			var rt *fvRuntime
			var v *fvVenue
			var a *fvAccountRT
			if name == "exit" {
				w, rt, v, a = alignRig(t, ledger.OrderPolicy{Mode: ledger.ExchangeFirst})
				w.setPrice(alignSym, 100)
				fvEventually(t, "the projected entry", func() bool {
					_ = a.mgr.Poll(false)
					ods := fvOpenOrders(rt, fvAccCrypt)
					return len(ods) == 1 && ods[0].Status == ormo.InOutStatusFullEnter
				})
			} else {
				w = newFVWorld(t, fvSpecs())
				w.setPrice(alignSym, 100)
				w.policy = ledger.OrderPolicy{Mode: ledger.ExchangeFirst}
				rt = w.start()
				t.Cleanup(rt.Stop)
				v, a = w.venues["fv-crypto"], rt.account(fvAccCrypt)
				fvBar(rt, alignSym, "2030-03-06 08:00", 100, nil)
			}
			v.onceMode(fvRest)
			fvBar(rt, alignSym, "2030-03-06 10:00", 100, func(job *strat.StratJob) {
				var err error
				if name == "exit" {
					if e := engine.Of(job).SubmitExit(&strat.ExitReq{Tag: "tp", Limit: 120, OrderType: core.OrderTypeLimit}); e != nil {
						err = e
					}
				} else if e := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "btc", Amount: 1, Limit: 70}); e != nil {
					err = e
				}
				if err != nil {
					t.Fatal(err)
				}
			})
			resting := ""
			fvEventually(t, "the resting limit", func() bool {
				for _, o := range fvFrozenSnapshot(t, a).Orders {
					if o.State == ledger.OrderAcknowledged {
						resting = o.ExchangeID
					}
				}
				return resting != ""
			})
			fvEventually(t, "its reports", v.reportsSettled)
			fvReady(t, a)
			creates := len(v.createLog())
			v.manualCancel(resting)
			fvEventually(t, "the order to end in the ledger", func() bool {
				for _, o := range fvFrozenSnapshot(t, a).Orders {
					if !fvTerminal(o.State) {
						return false
					}
				}
				return true
			})
			fvBar(rt, alignSym, "2030-03-06 11:00", 100, nil)
			time.Sleep(500 * time.Millisecond)
			fvReady(t, a)
			if after := v.createLog(); len(after) != creates {
				t.Fatalf("placed again: %+v", after[creates:])
			}
			fvEventually(t, "the robot's order", func() bool {
				_ = a.mgr.Poll(false)
				ods := fvOpenOrders(rt, fvAccCrypt)
				if name == "exit" {
					return len(ods) == 1 && ods[0].Status == ormo.InOutStatusFullEnter
				}
				// the unfilled entry ends, and tells the strategy why
				return len(ods) == 1 && ods[0].Status >= ormo.InOutStatusFullExit && ods[0].ExitTag == core.ExitTagForceExit &&
					ods[0].Info["status_msg"] == exacct.RejectVenueCanceled
			})
			if after := fvFrozenSnapshot(t, a); after.RiskFrozen {
				t.Fatalf("frozen: %s", fvFreezeReason(t, a))
			}
		})
	}
}
