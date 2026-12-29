package trader

import (
	"context"
	"fmt"
	"github.com/banbox/banbot/strat/engine"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func fvSpecs() []fvAccountSpec {
	return []fvAccountSpec{
		{Name: fvAccCrypt, Venue: "fv-crypto", Currency: "USDT", Cash: 100_000, Symbols: []string{"BTC/USDT:USDT"}, Absence: true},
		{Name: fvAccFut, Venue: "fv-cnfut", Currency: "CNY", Cash: 1_000_000, Symbols: []string{"ag2404", "ag2405"}},
		{Name: fvAccStock, Venue: "fv-cnstock", Currency: "CNY", Cash: 200_000, Symbols: []string{"600000"}},
	}
}

// fvOpenOrders lists the open round trips of an account in the runtime's order state.
func fvOpenOrders(rt *fvRuntime, account string) []*ormo.InOutOrder {
	m, lock := rt.env.deps.Orders.GetOpenODs(account)
	lock.Lock()
	defer lock.Unlock()
	list := make([]*ormo.InOutOrder, 0, len(m))
	for _, od := range m {
		list = append(list, od)
	}
	orders.SortOrdersByID(list)
	return list
}

// fvWaitSnapshot recovers the account's persisted orders (the fills come from a complete query of the venue) and
// polls its ledger snapshot until ok holds.
func fvWaitSnapshot(t *testing.T, a *fvAccountRT, ok func(ledger.AccountSnapshot) bool) ledger.AccountSnapshot {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if err := fvPullOrders(a); err != nil {
			t.Fatalf("%s recover: %v", a.spec.Name, err)
		}
		snap, err := a.borrow.Snapshot(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if ok(snap) {
			return snap
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: ledger never reached the expected state: positions=%+v orders=%d", a.spec.Name, snap.ActualPositions, len(snap.Orders))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// fvPullOrders books what the venue knows about the account's orders while the report worker runs. It must not go
// through RecoverPersisted, which is startup-only: it leaves the account unready, so a concurrent command is
// refused until the next periodic reconciliation and a concurrent worker step freezes the account.
func fvPullOrders(a *fvAccountRT) error {
	ctx := context.Background()
	return a.borrow.WithState(func(s *account.SharedAccount) error {
		executor := s.ExecutorFor(ctx)
		for after := ""; ; {
			ids, err := s.AccountStore.RecoveryOrdersAfter(ctx, after)
			if err != nil || len(ids) == 0 {
				return err
			}
			for _, id := range ids {
				if err := executor.Recover(id); err != nil {
					return err
				}
			}
			after = ids[len(ids)-1]
		}
	})
}

// fvBar feeds one closed 1h bar of an instrument of the world through the live Trader.
func fvBar(rt *fvRuntime, symbol, at string, price float64, do func(*strat.StratJob)) {
	rt.w.t.Helper()
	idx := -1
	for i, ins := range rt.env.setup.Instruments {
		if ins.Symbol == symbol {
			idx = i
		}
	}
	rt.w.setPrice(symbol, price)
	rt.env.feedWith(scnBar{Sym: idx, At: at, C: price}, func(job *strat.StratJob) {
		if do != nil && job.Ins.Symbol == symbol {
			do(job)
		}
	})
}

// fvBarErr is fvBar returning the feed error instead of failing the test, for a goroutine.
func fvBarErr(rt *fvRuntime, symbol, at string, price float64, do func(*strat.StratJob)) error {
	var ins *orm.Instrument
	for _, i := range rt.env.setup.Instruments {
		if i.Symbol == symbol {
			ins = i
		}
	}
	rt.w.setPrice(symbol, price)
	env := rt.env
	env.script = func(job *strat.StratJob) {
		if do != nil && !job.IsWarmUp() && job.Ins.Symbol == symbol {
			do(job)
		}
	}
	defer func() { env.script = nil }()
	start := env.ms(at)
	end := start + env.tfMS
	env.trader.SetTimeMS(end)
	evt := orm.NewDataSeriesFromKline(ins, fvTF, &banexg.Kline{Time: start, Open: price, High: price, Low: price, Close: price, Volume: 1e9, Quote: price * 1e9}, nil, true, true)
	evt.EndMS, evt.IsWarmUp = end, false
	if err := env.trader.FeedDataSeries(evt); err != nil {
		return err
	}
	return nil
}

func fvOpenLong(t *testing.T, tag string, amount float64) func(*strat.StratJob) {
	return func(job *strat.StratJob) {
		if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: tag, Amount: amount}); err != nil {
			t.Fatalf("open %s: %v", tag, err.Short())
		}
	}
}

// Two markets on two different brokers (plus a third): an order of each market reaches only its own broker, the
// accounts keep separate stores and books, an instrument of another market is refused with the typed error and
// nothing is sent, and the data venue of the stock market is not its broker.
func TestLiveFakeVenueTwoMarketsRouteToTheirOwnBroker(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice("BTC/USDT:USDT", 100)
	w.setPrice("600000", 10)
	rt := w.start()
	defer rt.Stop()
	crypto, stock, fut := w.venues["fv-crypto"], w.venues["fv-cnstock"], w.venues["fv-cnfut"]

	// the stock market reads its data from fv-cndata and trades on fv-cnstock
	sm := rt.symbols.MarketOf(rt.byIns["600000"])
	if sm == nil || sm.Label != "cnstock" || sm.DataVenueID() != "fv-cndata" || sm.TradeVenueID() != "fv-cnstock" {
		t.Fatalf("stock market: %+v", sm)
	}
	if cm := rt.symbols.MarketOf(rt.byIns["BTC/USDT:USDT"]); cm == nil || cm.DataVenueID() != "fv-crypto" || cm.TradeVenueID() != "fv-crypto" {
		t.Fatalf("crypto market: %+v", cm)
	}

	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 09:00", 100, fvOpenLong(t, "btc", 1))
	fvBar(rt, "BTC/USDT:USDT", "2030-03-06 10:00", 100, nil)
	fvBar(rt, "600000", "2030-03-06 10:00", 10, fvOpenLong(t, "stk", 1000))
	fvBar(rt, "600000", "2030-03-06 13:00", 10, nil)

	// strategy calls return before the venue is reached: wait for the senders
	fvEventually(t, "both brokers to receive their order", func() bool { return len(crypto.createLog()) == 1 && len(stock.createLog()) == 1 })
	if got := crypto.createLog(); len(got) != 1 || got[0].Symbol != "BTC/USDT:USDT" || got[0].Side != "buy" || got[0].Amount != 1 {
		t.Fatalf("crypto broker received %+v", got)
	}
	if got := stock.createLog(); len(got) != 1 || got[0].Symbol != "600000" || got[0].Side != "buy" || got[0].Amount != 1000 {
		t.Fatalf("stock broker received %+v", got)
	}
	if got := fut.createLog(); len(got) != 0 {
		t.Fatalf("the futures broker got orders of other markets: %+v", got)
	}
	if crypto.position("BTC/USDT:USDT") != 1 || stock.position("600000") != 1000 || crypto.position("600000") != 0 || stock.position("BTC/USDT:USDT") != 0 {
		t.Fatalf("positions: crypto=%v stock=%v", crypto.position("BTC/USDT:USDT"), stock.position("600000"))
	}

	// separate accounts: own keys, own ledgers
	ca, sa := rt.account(fvAccCrypt), rt.account(fvAccStock)
	if ca.key == sa.key || ca.key.SettlementDomain != "USDT" || sa.key.SettlementDomain != "CNY" {
		t.Fatalf("account keys: %+v %+v", ca.key, sa.key)
	}
	csnap := fvWaitSnapshot(t, ca, func(s ledger.AccountSnapshot) bool { return len(s.ActualPositions) == 1 })
	ssnap := fvWaitSnapshot(t, sa, func(s ledger.AccountSnapshot) bool { return len(s.ActualPositions) == 1 })
	if len(csnap.ActualPositions) != 1 || csnap.ActualPositions[0].Instrument.ID != "BTC/USDT:USDT" || csnap.ActualPositions[0].SignedSteps != 10 ||
		len(ssnap.ActualPositions) != 1 || ssnap.ActualPositions[0].Instrument.ID != "600000" || ssnap.ActualPositions[0].SignedSteps != 1000 {
		t.Fatalf("ledgers: crypto %+v stock %+v", csnap.ActualPositions, ssnap.ActualPositions)
	}
	if co, so := fvOpenOrders(rt, fvAccCrypt), fvOpenOrders(rt, fvAccStock); len(co) != 1 || co[0].Symbol != "BTC/USDT:USDT" || len(so) != 1 || so[0].Symbol != "600000" {
		t.Fatalf("open orders: %v %v", co, so)
	}

	// an instrument of another market is refused by the account, typed, and nothing reaches any broker
	req := &strat.EnterReq{StratName: fvStrat, Amount: 1, CommandID: "wrong-market"}
	for _, c := range []struct {
		account, symbol string
	}{{fvAccCrypt, "ag2404"}, {fvAccCrypt, "600000"}, {fvAccStock, "BTC/USDT:USDT"}, {fvAccFut, "BTC/USDT:USDT"}} {
		_, e := rt.account(c.account).mgr.EnterOrder(rt.byIns[c.symbol], fvTF, req)
		if e == nil || e.Code != errs.CodeNotSupport {
			t.Fatalf("%s order on %s: %v, want a not-supported refusal", c.account, c.symbol, e)
		}
	}
	if len(crypto.createLog()) != 1 || len(stock.createLog()) != 1 || len(fut.createLog()) != 0 {
		t.Fatal("a refused order was sent to a broker")
	}

	// base-currency conversion: the USDT account's value in the CNY base through the fixed fx rate, the CNY one as is
	cc := rt.env.deps.BaseConv(fvAccCrypt, fvOpenOrders(rt, fvAccCrypt))
	if cc.Base != "CNY" {
		t.Fatalf("base currency %q", cc.Base)
	}
	if v, ok := cc.Convert(100, "USDT", w.nowMS()); !ok || !fvNear(v, 720) {
		t.Fatalf("100 USDT = %v CNY (ok=%v), want 720", v, ok)
	}
	if v, ok := cc.Convert(10_000, "CNY", w.nowMS()); !ok || v != 10_000 {
		t.Fatalf("CNY is the base: %v %v", v, ok)
	}
	if v, ok := cc.Convert(1, "EUR", w.nowMS()); ok {
		t.Fatalf("a currency without a rate must be reported unavailable, got %v", v)
	}
}

func fvStoreOrders(t *testing.T, a *fvAccountRT) []ledger.StoredOrder {
	t.Helper()
	snap, err := a.borrow.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return snap.Orders
}

// fvRecover is the owner's recovery of uncertain orders: query the venue by client id, then reconcile the whole
// account against the venue's snapshot (the account admits nothing before it).
func fvRecover(t *testing.T, a *fvAccountRT, nowMS int64) error {
	t.Helper()
	if err := a.borrow.RecoverPersisted(context.Background()); err != nil {
		return err
	}
	return a.borrow.Reconcile("recover", nowMS)
}

// fvAsync runs f in its own goroutine and returns its completion channel.
func fvAsync(f func()) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	return done
}

// fvEventually polls cond for up to 10s.
func fvEventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func fvRetryLogs(rt *fvRuntime) int {
	return len(rt.logs.FilterMessage("hub: a frozen command could not be applied; it is offered again").All())
}

func fvOrderStates(t *testing.T, a *fvAccountRT) []ledger.RealOrderState {
	var out []ledger.RealOrderState
	for _, o := range fvStoreOrders(t, a) {
		out = append(out, o.State)
	}
	return out
}

// A create whose outcome is unknown (the venue timed out after the request was written, or lost it) is sent
// exactly once. The order stays Unknown, the manager keeps asking the hub with the same frozen command and the hub
// refuses to send it again; it is settled only by a query of the venue by client order id, never by a resend.
func TestLiveFakeVenueExecutionUnknownIsReconciledNotResent(t *testing.T) {
	prev := orders.HubRetryBase
	orders.HubRetryBase = 15 * time.Millisecond
	t.Cleanup(func() { orders.HubRetryBase = prev })
	var feedErr error
	var unknown ledger.StoredOrder
	run := func(t *testing.T, mode fvMode, absence bool) (*fvRuntime, *fvVenue, *fvAccountRT, <-chan struct{}) {
		feedErr = nil
		specs := fvSpecs()
		specs[0].Absence = absence
		w := newFVWorld(t, specs)
		w.manualRecovery = true
		w.setPrice("BTC/USDT:USDT", 100)
		rt := w.start()
		t.Cleanup(rt.Stop)
		v := w.venues["fv-crypto"]
		v.onceMode(mode)
		a := rt.account(fvAccCrypt)
		fvBar(rt, "BTC/USDT:USDT", "2030-03-06 08:00", 100, nil)
		done := fvAsync(func() {
			feedErr = fvBarErr(rt, "BTC/USDT:USDT", "2030-03-06 09:00", 100, func(job *strat.StratJob) {
				if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "btc", Amount: 1}); err != nil {
					t.Errorf("open: %v", err.Short())
				}
			})
		})
		// the request was sent once and the outcome is unknown
		fvEventually(t, "the unknown order in the store", func() bool {
			s, err := a.borrow.Snapshot(context.Background())
			if err == nil && len(s.Orders) == 1 && s.Orders[0].State == ledger.OrderUnknown {
				unknown = s.Orders[0]
				return true
			}
			return false
		})
		return rt, v, a, done
	}
	// the manager retries its frozen command while the order is unknown; nothing is sent again
	spin := func(t *testing.T, rt *fvRuntime, v *fvVenue, done <-chan struct{}) {
		before := fvRetryLogs(rt)
		fvEventually(t, "the manager to retry the frozen command", func() bool { return fvRetryLogs(rt) >= before+3 })
		if n := len(v.createLog()); n != 1 {
			t.Fatalf("an unknown outcome was resent: %d creates", n)
		}
		// the strategy call does not wait for the venue: it returned long ago and the order it holds is visibly
		// pending/unknown
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Fatal("the entry call blocked while its order was unknown")
		}
		if feedErr != nil {
			t.Fatalf("the entry call failed: %v", feedErr)
		}
		fvEventually(t, "the order to be marked unknown", func() bool {
			ods := fvOpenOrders(rt, fvAccCrypt)
			return len(ods) == 1 && rt.account(fvAccCrypt).mgr.SubmitState(ods[0].ID) == orders.SubmitStateUnknown
		})
	}

	t.Run("landed at the venue: reconciled to filled", func(t *testing.T) {
		rt, v, a, done := run(t, fvUnknownLanded, true)
		spin(t, rt, v, done)
		// past the deadline the strategy hears of the unknown outcome once; that is not a refusal
		a.mgr.Deps.Strategies.EnableRefusalLog()
		a.mgr.Mu.Lock()
		for id := range a.mgr.UnknownSince {
			a.mgr.UnknownSince[id] -= int64(time.Hour / time.Millisecond)
		}
		a.mgr.Mu.Unlock()
		fvEventually(t, "the unknown outcome to be reported", func() bool {
			_ = a.mgr.Poll(false)
			a.mgr.Mu.Lock()
			defer a.mgr.Mu.Unlock()
			return len(a.mgr.UnknownNotified) == 1
		})
		defer func() {
			if rows := a.mgr.Deps.Strategies.Refusals(a.mgr.Deps.DefaultAccount).Records; len(rows) != 0 {
				t.Errorf("an order that filled is listed as refused: %+v", rows)
			}
		}()
		if len(v.queryLog()) != 0 {
			t.Fatalf("the venue was queried before any recovery: %v", v.queryLog())
		}
		if err := fvRecover(t, a, rt.w.nowMS()); err != nil {
			t.Fatal(err)
		}
		<-done
		if !a.mgr.FlushSends(60 * time.Second) {
			t.Fatal("the sender never completed the frozen command after recovery")
		}
		snap := fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return len(s.ActualPositions) == 1 })
		if snap.ActualPositions[0].SignedSteps != 10 {
			t.Fatalf("after recovery: positions=%+v", snap.ActualPositions)
		}
		stored, err := a.service.Store().Order(context.Background(), unknown.Intent.ID)
		if err != nil || stored.State != ledger.OrderFilled || stored.FilledSteps != 10 {
			t.Fatalf("the unknown order must end filled: %+v %v", stored, err)
		}
		if q := v.queryLog(); len(q) == 0 || q[0] != stored.ClientID {
			t.Fatalf("recovery must query by client id %s: %v", stored.ClientID, q)
		}
		if got := v.createLog(); len(got) != 1 || v.position("BTC/USDT:USDT") != 1 {
			t.Fatalf("broker side: creates=%d position=%v", len(got), v.position("BTC/USDT:USDT"))
		}
		fvEventually(t, "the projected order to show the reconciled fill", func() bool {
			ods := fvOpenOrders(rt, fvAccCrypt)
			return len(ods) == 1 && ods[0].Enter.Filled == 1 && rt.account(fvAccCrypt).mgr.SubmitState(ods[0].ID) == ""
		})
	})

	t.Run("lost before the venue: an authoritative absence lets the entry be replaced", func(t *testing.T) {
		rt, v, a, done := run(t, fvUnknownLost, true)
		spin(t, rt, v, done)
		if err := fvRecover(t, a, rt.w.nowMS()); err != nil {
			t.Fatal(err)
		}
		<-done
		if !a.mgr.FlushSends(60 * time.Second) {
			t.Fatal("the sender never completed the frozen command after recovery")
		}
		// the first send is proven absent by a query by its client id: it never existed, so it is not filled
		stored, err := a.service.Store().Order(context.Background(), unknown.Intent.ID)
		if err != nil || stored.State == ledger.OrderUnknown || stored.State == ledger.OrderFilled || stored.FilledSteps != 0 {
			t.Fatalf("the lost order after recovery: %+v %v", stored, err)
		}
		if q := v.queryLog(); len(q) == 0 || q[0] != unknown.ClientID {
			t.Fatalf("the absence was not established by a query by client id %s: %v", unknown.ClientID, q)
		}
		// The lost request is never repeated under its own identity. The frozen entry command is still pending and
		// the proven absence makes it safe to replace the order: a second create under a NEW client id, and the
		// exposure is one position, not two.
		creates := v.createLog()
		if len(creates) < 1 || creates[0].Client != unknown.ClientID {
			t.Fatalf("creates: %+v", creates)
		}
		for _, c := range creates[1:] {
			if c.Client == unknown.ClientID {
				t.Fatalf("the unknown order was resent under its own client id: %+v", creates)
			}
		}
		if len(creates) != 2 || v.position("BTC/USDT:USDT") != 1 {
			t.Fatalf("after the replacement: creates=%d position=%v", len(creates), v.position("BTC/USDT:USDT"))
		}
		snap := fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return len(s.ActualPositions) == 1 })
		if snap.ActualPositions[0].SignedSteps != 10 {
			t.Fatalf("ledger: %+v", snap.ActualPositions)
		}
	})

	t.Run("lost before the venue: no authoritative absence keeps it unknown", func(t *testing.T) {
		rt, v, a, done := run(t, fvUnknownLost, false)
		spin(t, rt, v, done)
		for i := 0; i < 3; i++ {
			_ = fvRecover(t, a, rt.w.nowMS())
		}
		if st := fvOrderStates(t, a); len(st) != 1 || st[0] != ledger.OrderUnknown || st[0] == ledger.OrderFilled {
			t.Fatalf("an unprovable absence must stay unknown, got %v", st)
		}
		if got := v.createLog(); len(got) != 1 {
			t.Fatalf("creates: %d, want 1", len(got))
		}
		// past the deadline the strategy is told once, typed; the order is never resent
		a.mgr.Mu.Lock()
		for id := range a.mgr.UnknownSince {
			a.mgr.UnknownSince[id] -= int64(time.Hour / time.Millisecond)
		}
		a.mgr.Mu.Unlock()
		fvEventually(t, "the unknown-outcome failure to be raised", func() bool {
			_ = a.mgr.Poll(false)
			a.mgr.Mu.Lock()
			defer a.mgr.Mu.Unlock()
			return len(a.mgr.UnknownNotified) == 1
		})
		_ = a.mgr.Poll(false)
		// the strategy hears of it with its next bar, once
		fvBar(rt, "BTC/USDT:USDT", "2030-03-06 10:00", 100, nil)
		got := fvRejections(rt)
		if len(got) != 1 || got[0].Reason != account.RejectVenueUnknownDeadline || !got[0].Enter {
			t.Fatalf("the unknown-outcome failure must be delivered once, typed: %+v", got)
		}
		if got := v.createLog(); len(got) != 1 {
			t.Fatalf("creates: %d, want 1", len(got))
		}
		<-done
	})
}

// fvRollWorld runs the ag888 continuous series on the futures account up to the bar before the roll: 2 lots long on
// ag2404 through the real feeder and Trader. The roll to ag2405 takes effect at the 14:00 bar.
type fvRoll struct {
	w    *fvWorld
	rt   *fvRuntime
	feed *scnFeed
	fut  *fvVenue
}

func fvRollLine(rt *fvRuntime) *orm.FactorLine {
	a, b := rt.byIns["ag2404"], rt.byIns["ag2405"]
	return orm.NewFactorLine(rt.byIns["ag888"].ID, []orm.AdjPoint{
		{StartMS: rt.w.ms("2030-03-01 00:00"), Factor: 1, Share: 1, SubID: a.ID, Ins: a},
		{StartMS: rt.w.ms("2030-03-06 14:00"), Factor: 5000.0 / 5100.0, Share: 1, SubID: b.ID, Ins: b},
	})
}

func fvStartRoll(t *testing.T, w *fvWorld, rt *fvRuntime, open bool) *fvRoll {
	r := &fvRoll{w: w, rt: rt, fut: w.venues["fv-cnfut"]}
	history := []scnBar{{At: "2030-03-04 13:00", C: 4990}, {At: "2030-03-04 14:00", C: 4995}}
	r.feed = rt.env.attachFeeder(1, fvRollLine(rt), core.AdjFront, nil, history, nil)
	r.feed.warm("2030-03-05 09:00", 2)
	// the settlement clock (the wall clock on a live account, ticking all day) has opened trading day 03-06 before
	// the first order: otherwise the ledger may still call the first fill of the day "yesterday's" and choose a
	// close flag the two-sided venue model rightly refuses
	for _, a := range rt.accounts {
		if host := a.mgr.SettleHost(); host != nil && a.spec.Name == fvAccFut {
			if err := host.Tick(w.ms("2030-03-06 08:30")); err != nil {
				t.Fatal(err)
			}
		}
	}
	if open {
		r.bar("2030-03-06 09:00", 5000, func(job *strat.StratJob) {
			if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "long", Amount: 2}); err != nil {
				t.Fatalf("open: %v", err.Short())
			}
		})
		r.bar("2030-03-06 10:00", 5000, nil)
		r.bar("2030-03-06 13:00", 5000, nil)
	}
	fvSettleRollJob(t, rt)
	return r
}

// bar feeds one bar of the continuous series (the price of the contract in effect is set at the venue first).
func (r *fvRoll) bar(at string, price float64, do func(*strat.StratJob)) {
	r.w.t.Helper()
	r.feed.feedWith(scnBar{At: at, C: price}, func(e *scnEnv) {
		if do != nil {
			do(r.rt.job(fvAccFut, "ag888"))
		}
	})
}

// fvCommand is the frozen Hub command of a journal key, nil when the journal has none.
func fvCommand(a *fvAccountRT, kind, id string) *orders.HubFrozenCommand {
	a.mgr.Mu.Lock()
	defer a.mgr.Mu.Unlock()
	return a.mgr.Journal.Commands["ts/"+kind+"/"+id]
}

func fvRollIntent(a *fvAccountRT, id string) *orders.HubRollIntent {
	a.mgr.Mu.Lock()
	defer a.mgr.Mu.Unlock()
	if in := a.mgr.Journal.RollIntents[id]; in != nil {
		cp := *in
		return &cp
	}
	return nil
}

func fvOrderByID(rt *fvRuntime, account string, id int64) *ormo.InOutOrder {
	for _, od := range fvOpenOrders(rt, account) {
		if od.ID == id {
			return od
		}
	}
	return nil
}

func fvSteps(s ledger.AccountSnapshot, instrument string) int64 {
	for _, p := range s.ActualPositions {
		if p.Instrument.ID == instrument {
			return p.SignedSteps
		}
	}
	return 0
}

func fvSides(cs []fvCreate) []string {
	var out []string
	for _, c := range cs {
		out = append(out, fmt.Sprintf("%s %s %v", c.Side, c.Symbol, c.Amount))
	}
	return out
}

// A signal on the continuous series ag888 lands on the real contract in effect (ag2404, marked with the signal
// instrument); at the roll the old leg is sold on ag2404 and the new leg bought on ag2405, both sent to the
// broker with command identities derived from the old leg's order.
func TestLiveFakeVenueContinuousSignalRollsBothLegs(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice("ag2404", 5000)
	w.setPrice("ag2405", 5100)
	rt := w.start()
	defer rt.Stop()
	r := fvStartRoll(t, w, rt, true)
	a, job := rt.account(fvAccFut), rt.job(fvAccFut, "ag888")
	cont := rt.byIns["ag888"]

	if m := job.Facts().Mapped(); m == nil || m.Symbol != "ag2404" {
		t.Fatalf("contract in effect before the roll: %v", m)
	}
	fvEventually(t, "the entry fill", func() bool {
		ods := fvOpenOrders(rt, fvAccFut)
		return len(ods) == 1 && ods[0].Enter.Filled == 2
	})
	if len(fvOpenOrders(rt, fvAccFut)) != 1 {
		t.Fatal("expected one order")
	}
	old := fvOpenOrders(rt, fvAccFut)[0]
	if old.Symbol != "ag2404" || old.Sid != int64(rt.byIns["ag2404"].ID) || old.SignalSid() != cont.ID || old.SignalSymbol() != "ag888" {
		t.Fatalf("the order must live on the mapped contract: sym=%s sid=%d signal=%d/%s", old.Symbol, old.Sid, old.SignalSid(), old.SignalSymbol())
	}
	if got := r.fut.createLog(); len(got) != 1 || got[0].Symbol != "ag2404" || got[0].Side != "buy" || got[0].Amount != 2 {
		t.Fatalf("the entry must reach the broker once, on the contract: %v", fvSides(got))
	}
	oldID := old.ID

	// the roll bar: the data layer re-labels ag2405's bar and emits the roll event
	r.bar("2030-03-06 14:00", 5100, nil)
	r.bar("2030-03-06 15:00", 5100, nil)
	if m := job.Facts().Mapped(); m == nil || m.Symbol != "ag2405" {
		t.Fatalf("contract in effect after the roll: %v", m)
	}
	fvEventually(t, "both legs at the broker", func() bool { return len(r.fut.createLog()) == 3 })
	if got := fvSides(r.fut.createLog()); !slices.Equal(got, []string{"buy ag2404 2", "sell ag2404 2", "buy ag2405 2"}) {
		t.Fatalf("broker orders: %v", got)
	}
	if r.fut.position("ag2404") != 0 || r.fut.position("ag2405") != 2 {
		t.Fatalf("broker positions: ag2404=%v ag2405=%v", r.fut.position("ag2404"), r.fut.position("ag2405"))
	}
	// the legs are the commands derived from the old leg's order, the entry intent is closed
	exit, entry := fvCommand(a, "exit", strat.RollExitCommandID(core.ExitTagRoll, oldID)), fvCommand(a, "entry", strat.RollEntryCommandID(oldID))
	if exit == nil || !exit.Done || exit.Exit == nil {
		t.Fatalf("exit leg command %s: %+v", strat.RollExitCommandID(core.ExitTagRoll, oldID), exit)
	}
	if entry == nil || !entry.Done || entry.Pending == nil || entry.Pending.Create == nil || entry.Pending.Create.Instrument != "ag2405" {
		t.Fatalf("entry leg command %s: %+v", strat.RollEntryCommandID(oldID), entry)
	}
	if in := fvRollIntent(a, strat.RollEntryCommandID(oldID)); in == nil || !in.Placed || in.FromSymbol != "ag2404" || in.Qty != 2 {
		t.Fatalf("roll intent: %+v", in)
	}
	// projection: the old order is closed by the roll, the new one holds the position on ag2405
	live := func() []*ormo.InOutOrder {
		var out []*ormo.InOutOrder
		for _, od := range fvOpenOrders(rt, fvAccFut) {
			if od.Status < ormo.InOutStatusFullExit {
				out = append(out, od)
			}
		}
		return out
	}
	fvEventually(t, "the roll orders in the projection", func() bool {
		ods := live()
		return len(ods) == 1 && ods[0].Symbol == "ag2405" && ods[0].Enter.Filled == 2
	})
	if oo := fvOrderByID(rt, fvAccFut, oldID); oo == nil || oo.Status != ormo.InOutStatusFullExit || oo.ExitTag != core.ExitTagRoll {
		t.Fatalf("old leg: %+v", oo)
	}
	nw := live()[0]
	if nw.SignalSid() != cont.ID || nw.EnterTag != "long" || nw.Short {
		t.Fatalf("new leg: signal=%d tag=%q short=%v", nw.SignalSid(), nw.EnterTag, nw.Short)
	}
	snap := fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvSteps(s, "ag2405") == 2 })
	if fvSteps(snap, "ag2404") != 0 || fvSteps(snap, "ag2405") != 2 {
		t.Fatalf("ledger: %+v", snap.ActualPositions)
	}
	if n := len(rt.logs.FilterMessage("hub rejected an entry; it is dropped, not retried").All()); n != 0 {
		t.Fatalf("%d entries were rejected", n)
	}
}

// fvRestart tears the runtime down and builds it again over the same stores, journals and venue books, then replays
// the data of the day up to the roll bar as warm-up (the Trader's first live bar then reconciles pending rolls).
func fvRestart(t *testing.T, w *fvWorld, rt *fvRuntime, through, next string) (*fvRuntime, *fvRoll) {
	t.Helper()
	rt.Stop()
	nrt := w.start()
	t.Cleanup(nrt.Stop)
	fvSettleRollJob(t, nrt)
	r := &fvRoll{w: w, rt: nrt, fut: w.venues["fv-cnfut"]}
	history := []scnBar{{At: "2030-03-04 13:00", C: 4990}, {At: "2030-03-04 14:00", C: 4995}}
	n := 2
	for _, at := range []string{"2030-03-06 09:00", "2030-03-06 10:00", "2030-03-06 13:00", "2030-03-06 14:00", "2030-03-06 15:00", "2030-03-06 16:00"} {
		if at > through {
			break
		}
		price := 5000.0
		if at >= "2030-03-06 14:00" {
			price = 5100
		}
		history = append(history, scnBar{At: at, C: price})
		n++
	}
	r.feed = nrt.env.attachFeeder(1, fvRollLine(nrt), core.AdjFront, nil, history, nil)
	r.feed.warm(next, n)
	return nrt, r
}

func fvCreateKeys(v *fvVenue) []string {
	var out []string
	for _, c := range v.createLog() {
		out = append(out, fmt.Sprintf("%s %s %s off=%q", c.Client, c.Side, c.Symbol, c.Offset))
	}
	return out
}

// A restart in the middle of a roll finishes exactly the leg that is missing. The process dies while the entry leg
// on the new contract is in flight (the exit leg is at the broker and filled, the entry request is lost before it
// reached the broker). The rebuilt runtime never sells again; it settles the lost entry by client id and places the
// entry once, and a further restart after both legs repeats nothing.
func TestLiveFakeVenueRollRestartSendsOnlyTheMissingLeg(t *testing.T) {
	prev := orders.HubRetryBase
	orders.HubRetryBase = 15 * time.Millisecond
	t.Cleanup(func() { orders.HubRetryBase = prev })
	w := newFVWorld(t, fvSpecs())
	w.setPrice("ag2404", 5000)
	w.setPrice("ag2405", 5100)
	rt := w.start()
	t.Cleanup(rt.Stop)
	r := fvStartRoll(t, w, rt, true)
	oldID := fvOpenOrders(rt, fvAccFut)[0].ID
	v := r.fut
	// the entry request on the new contract is lost: the answer never comes and the process dies
	var lost atomic.Bool
	v.setMode(func(c fvCreate) fvMode {
		if c.Symbol == "ag2405" && lost.CompareAndSwap(false, true) {
			return fvUnknownLost
		}
		return fvFill
	})
	rt.env.feedErrs = func(error) {} // the runtime is torn down under the bar
	done := fvAsync(func() { r.bar("2030-03-06 14:00", 5100, nil) })
	fvEventually(t, "the exit and the lost entry at the broker", func() bool { return len(v.createLog()) >= 3 })
	if got := fvSides(v.createLog()); !slices.Equal(got[:3], []string{"buy ag2404 2", "sell ag2404 2", "buy ag2405 2"}) || v.position("ag2404") != 0 || v.position("ag2405") != 0 {
		t.Fatalf("first run: %v pos=%v/%v", got, v.position("ag2404"), v.position("ag2405"))
	}
	if n := len(v.createLog()); n != 3 {
		t.Fatalf("an unknown entry was resent: %v", fvCreateKeys(v))
	}
	sold := len(v.createsOf("ag2404"))
	// the process dies here
	rt.Stop()
	<-done

	// restart 1: the exit leg is done; the lost entry is settled by client id and the entry leg placed once
	w.specs[1].Absence = true
	rt, r = fvRestart(t, w, rt, "2030-03-06 15:00", "2030-03-06 16:00")
	a := rt.account(fvAccFut)
	_ = fvRecover(t, a, w.nowMS())
	r.bar("2030-03-06 16:00", 5100, nil)
	fvEventually(t, "the entry leg", func() bool { return v.position("ag2405") == 2 })
	time.Sleep(300 * time.Millisecond)
	t.Logf("after restart creates: %v", fvCreateKeys(v))
	if n := len(v.createsOf("ag2404")); n != sold {
		t.Fatalf("the exit leg was sent again: %d -> %d", sold, n)
	}
	if v.position("ag2404") != 0 || v.position("ag2405") != 2 {
		t.Fatalf("positions: ag2404=%v ag2405=%v", v.position("ag2404"), v.position("ag2405"))
	}
	landed := 0
	for _, c := range v.createsOf("ag2405") {
		if c.Mode == fvFill {
			landed++
		}
	}
	if landed != 1 {
		t.Fatalf("entry leg landed %d times: %v", landed, fvCreateKeys(v))
	}
	if in := fvRollIntent(a, strat.RollEntryCommandID(oldID)); in == nil || !in.Placed {
		t.Fatalf("roll intent after the entry: %+v", in)
	}
	keys := fvCreateKeys(v)

	// restart 2: both legs are done; replaying the roll bar repeats neither
	rt, r = fvRestart(t, w, rt, "2030-03-06 16:00", "2030-03-06 17:00")
	r.bar("2030-03-06 17:00", 5100, nil)
	time.Sleep(300 * time.Millisecond)
	if got := fvCreateKeys(v); !slices.Equal(got, keys) {
		t.Fatalf("restart after both legs sent orders: %v -> %v", keys, got)
	}
	a = rt.account(fvAccFut)
	snap := fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvSteps(s, "ag2405") == 2 })
	if fvSteps(snap, "ag2404") != 0 {
		t.Fatalf("ledger: %+v", snap.ActualPositions)
	}
	if exit, entry := fvCommand(a, "exit", strat.RollExitCommandID(core.ExitTagRoll, oldID)), fvCommand(a, "entry", strat.RollEntryCommandID(oldID)); exit == nil || !exit.Done || entry == nil {
		t.Fatalf("legs lost their command identities: %v %v", exit, entry)
	}
}

// A restart before the roll bar, with no roll in flight, rolls once when the roll bar then arrives.
func TestLiveFakeVenueRestartBeforeRollThenRollsOnce(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice("ag2404", 5000)
	w.setPrice("ag2405", 5100)
	rt := w.start()
	t.Cleanup(rt.Stop)
	fvStartRoll(t, w, rt, true)
	v := w.venues["fv-cnfut"]
	rt, r := fvRestart(t, w, rt, "2030-03-06 13:00", "2030-03-06 14:00")
	if len(v.createLog()) != 1 {
		t.Fatalf("restart sent orders: %v", fvCreateKeys(v))
	}
	r.bar("2030-03-06 14:00", 5100, nil)
	r.bar("2030-03-06 15:00", 5100, nil)
	fvEventually(t, "both legs", func() bool { return len(v.createLog()) == 3 })
	time.Sleep(300 * time.Millisecond)
	if got := fvSides(v.createLog()); !slices.Equal(got, []string{"buy ag2404 2", "sell ag2404 2", "buy ag2405 2"}) {
		t.Fatalf("broker orders: %v", got)
	}
}

func fvReceivable(s ledger.AccountSnapshot) float64 {
	var sum float64
	for _, r := range s.Receivables {
		sum += r.Amount.InexactFloat64()
	}
	return sum
}

// A cash dividend and a 2-for-1 split of a held share reach the live ledger through the real feeder: the
// position is restated and the dividend booked exactly once, also when the same event is delivered again and
// across a restart of the runtime; the account stays reconciled with the broker, which restates its own books.
func TestLiveFakeVenueCorpActionsRestateTheLedgerOnce(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice("600000", 10)
	rt := w.start()
	t.Cleanup(rt.Stop)
	v := w.venues["fv-cnstock"]
	sid := rt.byIns["600000"].ID
	divEx, divPay, splitEx := w.ms("2030-03-07 00:00"), w.ms("2030-03-11 00:00"), w.ms("2030-03-08 00:00")
	f1 := 10.0 / 9.5
	mk := func(rt *fvRuntime) *fvRoll {
		line := orm.NewFactorLine(sid, []orm.AdjPoint{{StartMS: divEx, Factor: f1, Share: 1}, {StartMS: splitEx, Factor: f1 * 2, Share: 2}})
		actions := []*orm.CorpAction{
			{Sid: sid, ExMS: divEx, Type: "dividend", Cash: 0.5, PayMS: divPay},
			{Sid: sid, ExMS: splitEx, Type: "split", Ratio: 2},
		}
		history := []scnBar{{At: "2030-03-04 10:00", C: 10}, {At: "2030-03-04 13:00", C: 10}, {At: "2030-03-05 10:00", C: 10}, {At: "2030-03-05 13:00", C: 10}}
		r := &fvRoll{w: w, rt: rt, fut: v}
		r.feed = rt.env.attachFeeder(4, line, core.AdjFront, actions, history, nil)
		return r
	}
	step := func(r *fvRoll, at string, price float64, do func(*strat.StratJob)) {
		t.Helper()
		w.setPrice("600000", price)
		r.feed.feedWith(scnBar{At: at, C: price}, func(e *scnEnv) {
			if do != nil {
				do(r.rt.job(fvAccStock, "600000"))
			}
		})
	}
	var seen []*orm.AdjEvent
	rt.env.deps.Strategies.AddAdjEventSub(func(evt *orm.AdjEvent) { seen = append(seen, evt) })
	r := mk(rt)
	r.feed.warm("2030-03-06 10:00", 4)
	a := rt.account(fvAccStock)
	step(r, "2030-03-06 10:00", 10, fvOpenLong(t, "stk", 1000))
	step(r, "2030-03-06 13:00", 10, nil)
	fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvSteps(s, "600000") == 1000 })

	// dividend ex 03-07: 0.5 per share declared, paid 03-11
	step(r, "2030-03-07 10:00", 9.5, nil)
	snap := fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvReceivable(s) > 0 })
	if got := fvReceivable(snap); got != 500 || fvSteps(snap, "600000") != 1000 {
		t.Fatalf("after the dividend ex-date: receivable=%v steps=%d", got, fvSteps(snap, "600000"))
	}
	step(r, "2030-03-07 13:00", 9.5, nil)

	// split ex 03-08: the broker restates its own position before the ex-date bar
	v.split("600000", 2)
	step(r, "2030-03-08 10:00", 4.75, nil)
	snap = fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvSteps(s, "600000") == 2000 })
	step(r, "2030-03-08 13:00", 4.75, nil)
	// the same event delivered twice changes nothing
	var corp []*orm.AdjEvent
	for _, e := range seen {
		if e.Kind == orm.AdjEventCorpAction {
			corp = append(corp, e)
		}
	}
	if len(corp) != 2 {
		t.Fatalf("corp action events from the feeder: %d, want 2 (dividend, split)", len(corp))
	}
	rt.env.deps.Strategies.ApplyAdjEvent(corp[1])
	snap = fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return true })
	if fvSteps(snap, "600000") != 2000 || fvReceivable(snap) != 500 {
		t.Fatalf("after the split: steps=%d receivable=%v", fvSteps(snap, "600000"), fvReceivable(snap))
	}
	if err := a.borrow.Reconcile("check", w.nowMS()); err != nil {
		t.Fatalf("the restated ledger does not match the broker: %v", err)
	}
	if v.position("600000") != 2000 || len(v.createLog()) != 1 {
		t.Fatalf("broker: position=%v creates=%d", v.position("600000"), len(v.createLog()))
	}

	// pay date 03-11: the receivable becomes cash, once
	v.mu.Lock()
	v.cash += 500 // the broker pays the dividend
	v.mu.Unlock()
	step(r, "2030-03-11 10:00", 4.75, nil)
	snap = fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvReceivable(s) == 0 })
	cashAfterPay := snap.AccountSettledCash
	step(r, "2030-03-11 13:00", 4.75, nil)

	// restart: the replay of the ex-dates is warm-up and must not restate or pay again
	rt.Stop()
	rt = w.start()
	t.Cleanup(rt.Stop)
	r = mk(rt)
	r.feed.warm("2030-03-12 10:00", 8)
	a = rt.account(fvAccStock)
	step(r, "2030-03-12 10:00", 4.75, nil)
	step(r, "2030-03-12 13:00", 4.75, nil)
	snap, err := a.borrow.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if fvSteps(snap, "600000") != 2000 || fvReceivable(snap) != 0 || !snap.AccountSettledCash.Equal(cashAfterPay) {
		t.Fatalf("after the restart: steps=%d receivable=%v cash=%v want %v", fvSteps(snap, "600000"), fvReceivable(snap), snap.AccountSettledCash, cashAfterPay)
	}
	if err := a.borrow.Reconcile("check", w.nowMS()); err != nil {
		t.Fatalf("after the restart: %v", err)
	}
	if len(v.createLog()) != 1 || v.position("600000") != 2000 {
		t.Fatalf("broker after the restart: position=%v creates=%d", v.position("600000"), len(v.createLog()))
	}
}

// A restart between the dividend's ex-date and its pay date: the declared receivable survives in the ledger and
// is paid on the pay date by the restarted runtime, although the data layer announces the ex-date only once (the
// replay after the restart is warm-up); the payment is booked exactly once.
func TestLiveFakeVenueDividendPaidAfterRestartBetweenExAndPay(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice("600000", 10)
	rt := w.start()
	t.Cleanup(rt.Stop)
	v := w.venues["fv-cnstock"]
	sid := rt.byIns["600000"].ID
	divEx, divPay := w.ms("2030-03-07 00:00"), w.ms("2030-03-11 00:00")
	f1 := 10.0 / 9.5
	mk := func(rt *fvRuntime) *fvRoll {
		line := orm.NewFactorLine(sid, []orm.AdjPoint{{StartMS: divEx, Factor: f1, Share: 1}})
		actions := []*orm.CorpAction{{Sid: sid, ExMS: divEx, Type: "dividend", Cash: 0.5, PayMS: divPay}}
		history := []scnBar{{At: "2030-03-04 10:00", C: 10}, {At: "2030-03-04 13:00", C: 10}, {At: "2030-03-05 10:00", C: 10}, {At: "2030-03-05 13:00", C: 10}}
		r := &fvRoll{w: w, rt: rt, fut: v}
		r.feed = rt.env.attachFeeder(4, line, core.AdjFront, actions, history, nil)
		return r
	}
	step := func(r *fvRoll, at string, price float64, do func(*strat.StratJob)) {
		t.Helper()
		w.setPrice("600000", price)
		r.feed.feedWith(scnBar{At: at, C: price}, func(e *scnEnv) {
			if do != nil {
				do(r.rt.job(fvAccStock, "600000"))
			}
		})
	}
	r := mk(rt)
	r.feed.warm("2030-03-06 10:00", 4)
	a := rt.account(fvAccStock)
	step(r, "2030-03-06 10:00", 10, fvOpenLong(t, "stk", 1000))
	step(r, "2030-03-06 13:00", 10, nil)
	fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvSteps(s, "600000") == 1000 })
	step(r, "2030-03-07 10:00", 9.5, nil)
	snap := fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvReceivable(s) > 0 })
	if got := fvReceivable(snap); got != 500 {
		t.Fatalf("after the ex-date: receivable=%v, want 500", got)
	}
	step(r, "2030-03-07 13:00", 9.5, nil)
	cashBefore := snap.AccountSettledCash

	// restart between the ex-date and the pay date
	rt.Stop()
	rt = w.start()
	t.Cleanup(rt.Stop)
	r = mk(rt)
	r.feed.warm("2030-03-08 10:00", 8)
	a = rt.account(fvAccStock)
	step(r, "2030-03-08 10:00", 9.5, nil)
	snap, err := a.borrow.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if fvReceivable(snap) != 500 || !snap.AccountSettledCash.Equal(cashBefore) {
		t.Fatalf("after the restart: receivable=%v cash=%v want 500 and %v", fvReceivable(snap), snap.AccountSettledCash, cashBefore)
	}

	// pay date 03-11: the broker pays, the receivable becomes cash, once
	v.mu.Lock()
	v.cash += 500
	v.mu.Unlock()
	step(r, "2030-03-11 10:00", 9.5, nil)
	snap = fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvReceivable(s) == 0 })
	if want := cashBefore.Add(dnum.NewFromInt(500)); !snap.AccountSettledCash.Equal(want) {
		t.Fatalf("cash after the pay date = %v, want %v", snap.AccountSettledCash, want)
	}
	step(r, "2030-03-11 13:00", 9.5, nil)
	step(r, "2030-03-12 10:00", 9.5, nil)
	snap, err = a.borrow.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if fvReceivable(snap) != 0 || !snap.AccountSettledCash.Equal(cashBefore.Add(dnum.NewFromInt(500))) {
		t.Fatalf("after the pay date: receivable=%v cash=%v", fvReceivable(snap), snap.AccountSettledCash)
	}
	if err := a.borrow.Reconcile("check", w.nowMS()); err != nil {
		t.Fatalf("after the payment: %v", err)
	}
}

// The dividend's ex-date falls entirely inside the downtime of the runtime: the replay after the restart is
// warm-up, so the data layer pushes nothing. The embedded account finds the action in the corp_action store,
// declares the dividend after the restart and pays it at the pay date, once.
func TestLiveFakeVenueDividendExDateInsideDowntime(t *testing.T) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice("600000", 10)
	rt := w.start()
	t.Cleanup(rt.Stop)
	v := w.venues["fv-cnstock"]
	sid := rt.byIns["600000"].ID
	divEx, divPay := w.ms("2030-03-07 00:00"), w.ms("2030-03-11 00:00")
	f1 := 10.0 / 9.5
	action := &orm.CorpAction{Sid: sid, ExMS: divEx, Type: "dividend", Cash: 0.5, PayMS: divPay}
	mk := func(rt *fvRuntime) *fvRoll {
		line := orm.NewFactorLine(sid, []orm.AdjPoint{{StartMS: divEx, Factor: f1, Share: 1}})
		history := []scnBar{{At: "2030-03-04 10:00", C: 10}, {At: "2030-03-04 13:00", C: 10}, {At: "2030-03-05 10:00", C: 10}, {At: "2030-03-05 13:00", C: 10}}
		r := &fvRoll{w: w, rt: rt, fut: v}
		r.feed = rt.env.attachFeeder(4, line, core.AdjFront, []*orm.CorpAction{action}, history, nil)
		return r
	}
	step := func(r *fvRoll, at string, price float64, do func(*strat.StratJob)) {
		t.Helper()
		w.setPrice("600000", price)
		r.feed.feedWith(scnBar{At: at, C: price}, func(e *scnEnv) {
			if do != nil {
				do(r.rt.job(fvAccStock, "600000"))
			}
		})
	}
	r := mk(rt)
	r.feed.warm("2030-03-06 10:00", 4)
	a := rt.account(fvAccStock)
	step(r, "2030-03-06 10:00", 10, fvOpenLong(t, "stk", 1000))
	step(r, "2030-03-06 13:00", 10, nil)
	snap := fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvSteps(s, "600000") == 1000 })
	cashBefore := snap.AccountSettledCash

	// stopped over the ex-date 03-07
	rt.Stop()
	w.corp = []*orm.CorpAction{action}
	rt = w.start()
	t.Cleanup(rt.Stop)
	r = mk(rt)
	r.feed.warm("2030-03-08 10:00", 8)
	a = rt.account(fvAccStock)
	step(r, "2030-03-08 10:00", 9.5, nil)
	snap = fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvReceivable(s) > 0 })
	if got := fvReceivable(snap); got != 500 || fvSteps(snap, "600000") != 1000 || !snap.AccountSettledCash.Equal(cashBefore) {
		t.Fatalf("after the restart: receivable=%v steps=%d cash=%v want 500, 1000, %v", got, fvSteps(snap, "600000"), snap.AccountSettledCash, cashBefore)
	}

	v.mu.Lock()
	v.cash += 500
	v.mu.Unlock()
	step(r, "2030-03-11 10:00", 9.5, nil)
	snap = fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvReceivable(s) == 0 })
	if want := cashBefore.Add(dnum.NewFromInt(500)); !snap.AccountSettledCash.Equal(want) {
		t.Fatalf("cash after the pay date = %v, want %v", snap.AccountSettledCash, want)
	}
	step(r, "2030-03-12 10:00", 9.5, nil)
	snap, err := a.borrow.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if fvReceivable(snap) != 0 || !snap.AccountSettledCash.Equal(cashBefore.Add(dnum.NewFromInt(500))) || fvSteps(snap, "600000") != 1000 {
		t.Fatalf("after the pay date: receivable=%v cash=%v steps=%d", fvReceivable(snap), snap.AccountSettledCash, fvSteps(snap, "600000"))
	}
	if err := a.borrow.Reconcile("check", w.nowMS()); err != nil {
		t.Fatalf("after the payment: %v", err)
	}
}
