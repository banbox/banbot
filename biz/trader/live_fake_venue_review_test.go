package trader

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/testkit"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg"
)

// restingTakeProfit is alignRig plus a resting limit exit of the robot.
func restingTakeProfit(t *testing.T) (*fvWorld, *fvRuntime, *fvVenue, *fvAccountRT, string) {
	t.Helper()
	w, rt, v, a := alignRig(t, ledger.OrderPolicy{Mode: ledger.ExchangeFirst})
	w.setPrice(alignSym, 100)
	fvEventually(t, "the projected entry", func() bool {
		_ = a.mgr.Poll(false)
		return len(fvOpenOrders(rt, fvAccCrypt)) == 1
	})
	v.onceMode(fvRest)
	fvBar(rt, alignSym, "2030-03-06 10:00", 100, func(job *strat.StratJob) {
		if err := engine.Of(job).SubmitExit(&strat.ExitReq{Tag: "tp", Limit: 120, OrderType: core.OrderTypeLimit}); err != nil {
			t.Fatal(err.Short())
		}
	})
	resting := ""
	fvEventually(t, "the resting take-profit", func() bool {
		for _, o := range fvFrozenSnapshot(t, a).Orders {
			if o.State == ledger.OrderAcknowledged {
				resting = o.ExchangeID
			}
		}
		return resting != ""
	})
	fvEventually(t, "its reports", v.reportsSettled)
	fvReady(t, a)
	return w, rt, v, a, resting
}

// A fill that happens on the venue after the operator's preview, while the alignment cancels the robot's orders,
// must not be booked under that confirmation.
func TestLiveFakeVenueAlignDoesNotBookWhatWasNotPreviewed(t *testing.T) {
	_, _, v, a, _ := restingTakeProfit(t)
	v.manual(alignSym, banexg.OdSideSell, 0.5, 0, 0, false)
	fvFrozen(t, a)
	preview, err := a.borrow.PreviewAlignment(context.Background())
	if err != nil || len(preview.Blockers) != 0 || len(preview.CancelOrders) != 1 {
		t.Fatalf("preview %+v %v", preview, err)
	}
	v.mu.Lock()
	v.onCancel = func() {
		v.mu.Lock()
		v.onCancel = nil
		v.mu.Unlock()
		v.manual(alignSym, banexg.OdSideSell, 0.2, 0, 0, false)
	}
	v.mu.Unlock()
	done, err := a.borrow.ApplyAlignment(context.Background(), preview.Digest, "admin")
	if err != nil {
		t.Fatal(err)
	}
	after := fvFrozenSnapshot(t, a)
	if done.Applied || len(done.Blockers) == 0 || !after.RiskFrozen || after.ActualPositions[0].SignedSteps != 10 {
		t.Fatalf("booked an unconfirmed fill: %+v\n%+v", done, after.ActualPositions)
	}
	time.Sleep(100 * time.Millisecond)
	preview, err = a.borrow.PreviewAlignment(context.Background())
	if err != nil || len(preview.Orders) != 2 {
		t.Fatalf("new preview %+v %v", preview, err)
	}
	if done, err = a.borrow.ApplyAlignment(context.Background(), preview.Digest, "admin"); err != nil || !done.Applied {
		t.Fatalf("apply %+v %v", done, err)
	}
	if after = fvFrozenSnapshot(t, a); after.RiskFrozen || after.ActualPositions[0].SignedSteps != 3 {
		t.Fatalf("after %+v", after.ActualPositions)
	}
}

// Two confirmations of the same preview book it once.
func TestLiveFakeVenueAlignConcurrentApply(t *testing.T) {
	_, _, v, a := alignRig(t)
	v.manual(alignSym, banexg.OdSideSell, 0.4, -4, 0.04, false)
	fvFrozen(t, a)
	preview, err := a.borrow.PreviewAlignment(context.Background())
	if err != nil || len(preview.Blockers) != 0 {
		t.Fatalf("preview %+v %v", preview, err)
	}
	type result struct {
		applied bool
		err     error
	}
	out := make(chan result, 2)
	for range 2 {
		go func() {
			done, err := a.borrow.ApplyAlignment(context.Background(), preview.Digest, "admin")
			out <- result{done.Applied, err}
		}()
	}
	applied := 0
	for range 2 {
		r := <-out
		t.Logf("applied=%v err=%v", r.applied, r.err)
		if r.applied {
			applied++
		}
	}
	after := fvFrozenSnapshot(t, a)
	if applied != 1 || after.RiskFrozen || after.ActualPositions[0].SignedSteps != 6 || !alignNear(after.AccountSettledCash.InexactFloat64(), 100_000-4-0.04) {
		t.Fatalf("applied %d after %+v", applied, after)
	}
}

// fillPart executes amount of a resting order and reports it, as a partial fill on the venue does.
func (v *fvVenue) fillPart(id string, amount float64) {
	v.mu.Lock()
	od := v.orders[id]
	price := v.prices[od.Symbol]
	v.pos[od.Symbol] += amount
	od.Filled, od.Cost, od.Average, od.Status = amount, amount*price, price, banexg.OdStatusPartFilled
	od.Fee, od.LastUpdateTimestamp = &banexg.Fee{Currency: v.currency}, v.nowMS()
	v.reportsOwed++
	report := &banexg.MyTrade{Trade: banexg.Trade{Symbol: od.Symbol, Order: od.ID, Side: od.Side, Amount: amount, Price: price, Timestamp: v.nowMS()}, ClientID: od.ClientOrderID, Filled: amount}
	v.mu.Unlock()
	v.trades <- report
}

// A partly filled entry limit cancelled on the exchange keeps its stop-loss on what was filled.
func TestLiveFakeVenueExternalCancelOfAPartlyFilledEntryKeepsItsStop(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice(alignSym, 100)
	w.policy = ledger.OrderPolicy{Mode: ledger.ExchangeFirst}
	rt := w.start()
	t.Cleanup(rt.Stop)
	v, a := w.venues["fv-crypto"], rt.account(fvAccCrypt)
	fvBar(rt, alignSym, "2030-03-06 08:00", 100, nil)
	v.onceMode(fvRest)
	fvBar(rt, alignSym, "2030-03-06 10:00", 100, func(job *strat.StratJob) {
		if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "btc", Amount: 1, Limit: 99, StopLoss: 80}); err != nil {
			t.Fatal(err.Short())
		}
	})
	w.setPrice(alignSym, 99)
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
	v.fillPart(resting, 0.4)
	fvEventually(t, "the partial fill", func() bool {
		s := fvFrozenSnapshot(t, a)
		return len(s.ActualPositions) == 1 && s.ActualPositions[0].SignedSteps == 4
	})
	fvEventually(t, "its reports", v.reportsSettled)
	fvReady(t, a)
	v.manualCancel(resting)
	fvEventually(t, "the order to end", func() bool {
		for _, o := range fvFrozenSnapshot(t, a).Orders {
			if !fvTerminal(o.State) {
				return false
			}
		}
		return true
	})
	fvReady(t, a)
	if v.position(alignSym) != 0.4 {
		t.Fatalf("placed again or lost: venue holds %v, %+v", v.position(alignSym), v.createLog())
	}
	w.setPrice(alignSym, 75)
	fvBar(rt, alignSym, "2030-03-06 11:00", 75, nil)
	fvEventually(t, "the stop-loss to close the filled part", func() bool { return v.position(alignSym) == 0 })
}

// fvHeldPort is the robot's hub port; while hold is set, entry commands wait for it to close, as a slow hub
// would make them.
type fvHeldPort struct {
	*testkit.LocalHubPort
	hold atomic.Pointer[chan struct{}]
}

func (p *fvHeldPort) ApplyPendingCommand(ctx context.Context, key ledger.AccountKey, command exacct.PendingCommand) (int64, error) {
	if release := p.hold.Load(); release != nil {
		<-*release
	}
	return p.LocalHubPort.ApplyPendingCommand(ctx, key, command)
}

// Entries submitted while the account is frozen are never sent, also when the owner only sees them after the
// unfreeze; they are recorded as refused, and an entry submitted after the unfreeze is sent.
func TestLiveFakeVenueFrozenAccountSendsNothingAndKeepsNoIntent(t *testing.T) {
	_, rt, v, a := alignRig(t)
	a.mgr.Deps.Strategies.EnableRefusalLog()
	release := make(chan struct{})
	a.port.hold.Store(&release)
	if err := a.borrow.FreezeFailureWithCause("test", nil, 1); err != nil {
		t.Fatal(err)
	}
	creates := len(v.createLog())
	for _, at := range []string{"2030-03-06 10:00", "2030-03-06 11:00"} {
		fvBar(rt, alignSym, at, 90, func(job *strat.StratJob) {
			for _, req := range []*strat.EnterReq{{Tag: "more", Amount: 1}, {Tag: "lim", Amount: 1, Limit: 80}} {
				if err := engine.Of(job).SubmitEnter(req); err != nil {
					t.Error("enter while frozen:", err)
				}
			}
		})
	}
	if err := a.borrow.Unfreeze(context.Background(), "admin"); err != nil {
		t.Fatal(err)
	}
	close(release)
	if !a.mgr.FlushSends(60 * time.Second) {
		t.Fatal("the sender never finished")
	}
	rows := a.mgr.Deps.Strategies.Refusals(a.mgr.Deps.DefaultAccount).Records
	for _, row := range rows {
		if row.Code != exacct.RejectEntryBeforeUnfreeze {
			t.Fatalf("refusal %+v", row)
		}
	}
	if len(rows) != 4 {
		t.Fatalf("recorded %d refusals: %+v", len(rows), rows)
	}
	if n := len(v.createLog()); n != creates {
		t.Fatalf("sent after the freeze: %+v", v.createLog()[creates:])
	}
	fvReady(t, a)
	fvBar(rt, alignSym, "2030-03-06 12:00", 90, fvOpenLong(t, "after", 1))
	fvEventually(t, "the entry submitted after the unfreeze", func() bool { return len(v.createLog()) == creates+1 })
}

// Trades the user made just before the robot's first start are part of its opening balance: the history window
// reaches back over them and they must neither be booked nor make the preview fail.
func TestLiveFakeVenueAlignIgnoresTradesInsideTheOpeningBalance(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice(alignSym, 100)
	v := w.venues["fv-crypto"]
	v.quiet = true
	w.last = w.ms("2030-03-06 08:00") - 1000
	v.manual(alignSym, banexg.OdSideBuy, 0.5, 0, 0, false)
	v.manual(alignSym, banexg.OdSideSell, 0.5, 0, 0, false)
	v.quiet = false
	rt := w.start()
	t.Cleanup(rt.Stop)
	a := rt.account(fvAccCrypt)
	// the harness funds its account without the live opening-balance event: record it as taken at the start
	if _, err := a.service.Store().ApplyCashEvent(context.Background(), ledger.CashEvent{ID: "live-capital-bootstrap-v1",
		Kind: ledger.Reconciliation, Postings: []ledger.CashPosting{{Amount: dnum.Zero}}, AtMS: w.ms("2030-03-06 08:00") - 500}); err != nil {
		t.Fatal(err)
	}
	fvBar(rt, alignSym, "2030-03-06 08:00", 100, nil)
	fvReady(t, a)
	v.manual(alignSym, banexg.OdSideBuy, 0.5, 0, 0, false)
	fvFrozen(t, a)
	preview, err := a.borrow.PreviewAlignment(context.Background())
	if err != nil || len(preview.Orders) != 1 || !strings.Contains(strings.Join(preview.Blockers, ";"), "does not only close") {
		t.Fatalf("preview %+v %v", preview, err)
	}
}

// A protective exit the venue keeps refusing is sent ProtectionAttempts times, each after the hold.
func TestLiveFakeVenueRefusedProtectionIsBounded(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice(alignSym, 100)
	rt := w.start()
	t.Cleanup(rt.Stop)
	v, a := w.venues["fv-crypto"], rt.account(fvAccCrypt)
	fvBar(rt, alignSym, "2030-03-06 08:00", 100, nil)
	fvBar(rt, alignSym, "2030-03-06 09:00", 100, func(job *strat.StratJob) {
		if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "btc", Amount: 1, StopLoss: 95}); err != nil {
			t.Fatal(err.Short())
		}
	})
	fvEventually(t, "the entry", func() bool { return v.position(alignSym) == 1 })
	fvEventually(t, "its reports", v.reportsSettled)
	fvReady(t, a)
	v.setMode(func(fvCreate) fvMode { return fvRefuse })
	base := len(v.createLog())
	w.setPrice(alignSym, 90)
	for _, at := range []string{"2030-03-06 10:00", "2030-03-06 11:00", "2030-03-06 12:00", "2030-03-06 13:00", "2030-03-06 14:00", "2030-03-06 15:00"} {
		fvBar(rt, alignSym, at, 90, nil)
		time.Sleep(300 * time.Millisecond)
	}
	if n := len(v.createLog()) - base; n != 3 {
		t.Fatalf("sent %d times", n)
	}
}

// A take-profit limit order of a triggered protection that the user cancels is sent again after the hold: the
// position does not lose its exit because of one manual cancel.
func TestLiveFakeVenueExternalCancelOfAProtectiveExitIsSentAgain(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice(alignSym, 100)
	w.policy = ledger.OrderPolicy{Mode: ledger.ExchangeFirst}
	rt := w.start()
	t.Cleanup(rt.Stop)
	v, a := w.venues["fv-crypto"], rt.account(fvAccCrypt)
	fvBar(rt, alignSym, "2030-03-06 08:00", 100, nil)
	fvBar(rt, alignSym, "2030-03-06 09:00", 100, func(job *strat.StratJob) {
		if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "btc", Amount: 1, TakeProfit: 105, TakeProfitLimit: 106}); err != nil {
			t.Fatal(err.Short())
		}
	})
	fvEventually(t, "the entry", func() bool { return v.position(alignSym) == 1 })
	fvEventually(t, "its reports", v.reportsSettled)
	fvReady(t, a)
	v.setMode(func(fvCreate) fvMode { return fvRest })
	base := len(v.createLog())
	w.setPrice(alignSym, 106)
	fvBar(rt, alignSym, "2030-03-06 10:00", 106, nil)
	resting := ""
	fvEventually(t, "the resting take-profit", func() bool {
		for _, o := range fvFrozenSnapshot(t, a).Orders {
			if o.State == ledger.OrderAcknowledged {
				resting = o.ExchangeID
			}
		}
		return resting != ""
	})
	fvEventually(t, "its reports", v.reportsSettled)
	fvReady(t, a)
	v.manualCancel(resting)
	fvEventually(t, "the protection to be sent again", func() bool { return len(v.createLog()) > base+1 })
	if v.position(alignSym) != 1 || len(fvFrozenSnapshot(t, a).Lots) != 1 {
		t.Fatalf("position %v", v.position(alignSym))
	}
}

// A venue truncates the profit of a close (Binance: 0.00071999 where the exact value is 0.00072). That rounding
// neither freezes the account nor blocks an alignment; a difference of more than rounding still does.
func TestLiveFakeVenueCashRounding(t *testing.T) {
	_, _, v, a := alignRig(t)
	drift := func(by float64) {
		v.mu.Lock()
		v.cash += by
		v.mu.Unlock()
	}
	v.manual(alignSym, banexg.OdSideSell, 0.4, -4, 0.04, false)
	drift(-1e-8)
	fvFrozen(t, a)
	preview, err := a.borrow.PreviewAlignment(context.Background())
	if err != nil || len(preview.Blockers) != 0 {
		t.Fatalf("preview %+v %v", preview, err)
	}
	lifts := fvFrozenSnapshot(t, a).RiskLifts
	if done, err := a.borrow.ApplyAlignment(context.Background(), preview.Digest, "admin"); err != nil || !done.Applied {
		t.Fatalf("apply %+v %v", done, err)
	}
	fvReady(t, a)
	if lifted := fvFrozenSnapshot(t, a).RiskLifts; lifted != lifts+1 {
		t.Fatalf("an applied alignment lifts the freeze once, counted %d after %d", lifted, lifts)
	}
	drift(-1e-8)
	if err := a.borrow.Reconcile("rounding", 2); err != nil {
		t.Fatal(err)
	}
	after := fvFrozenSnapshot(t, a)
	if after.RiskFrozen || !alignNear(after.AccountSettledCash.InexactFloat64(), 100_000-4-0.04-2e-8) {
		t.Fatalf("after %+v", after)
	}
	drift(-1e-5)
	if err := a.borrow.Reconcile("not-rounding", 3); err == nil {
		t.Fatal("a real difference was absorbed")
	}
}
