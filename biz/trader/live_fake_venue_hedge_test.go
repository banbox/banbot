package trader

import (
	"github.com/banbox/banbot/strat/engine"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// Orders on a two-sided (hedged) futures instrument carry the offset the rule set chose (open, close_today,
// close_yesterday) and the position side, and the venue refuses a wrong one. A lot opened today is closed with
// close_today; the next trading day the rest is closed with close_yesterday; both name the long position.
func TestLiveFakeVenueHedgedOrdersCarryOffsetAndPositionSide(t *testing.T) {
	t.Run("closed the same day", func(t *testing.T) { fvHedgedRoundTrip(t, "2030-03-06", "close_today") })
	t.Run("closed the next day", func(t *testing.T) { fvHedgedRoundTrip(t, "2030-03-07", "close_yesterday") })
}

// fvHedgedRoundTrip opens a long on day 03-06 and closes it on closeDay; the close must carry wantOffset.
func fvHedgedRoundTrip(t *testing.T, closeDay, wantOffset string) {
	w := newFVWorld(t, fvSpecs())
	w.setPrice("ag2404", 5000)
	w.setPrice("ag2405", 5100)
	rt := w.start()
	defer rt.Stop()
	// ag888 stays mapped to ag2404 (a one-point factor line: no roll)
	a2404 := rt.byIns["ag2404"]
	line := orm.NewFactorLine(rt.byIns["ag888"].ID, []orm.AdjPoint{{StartMS: rt.w.ms("2030-03-01 00:00"), Factor: 1, Share: 1, SubID: a2404.ID, Ins: a2404}})
	r := &fvRoll{w: w, rt: rt, fut: w.venues["fv-cnfut"]}
	history := []scnBar{{At: "2030-03-04 13:00", C: 4990}, {At: "2030-03-04 14:00", C: 4995}}
	r.feed = rt.env.attachFeeder(1, line, core.AdjFront, nil, history, nil)
	r.feed.warm("2030-03-05 09:00", 2)
	// the settlement clock (the wall clock in production, ticking all day) has opened trading day 03-06 before the
	// first order, as it has on a live account
	if err := rt.account(fvAccFut).mgr.SettleHost().Tick(rt.w.ms("2030-03-06 08:30")); err != nil {
		t.Fatal(err)
	}
	// two lots opened today, closed the same day: today's quantity is closed
	// with close_today
	r.bar("2030-03-06 09:00", 5000, func(job *strat.StratJob) {
		if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "long", Amount: 2}); err != nil {
			t.Fatalf("open: %v", err.Short())
		}
	})
	fvEventually(t, "the entry fill", func() bool {
		ods := fvOpenOrders(rt, fvAccFut)
		return len(ods) == 1 && ods[0].Enter.Filled == 2
	})
	r.bar("2030-03-06 10:00", 5000, nil)
	if closeDay != "2030-03-06" {
		// the settlement clock passes the end of day 1 and opens day 2: the lot is yesterday's
		if err := rt.account(fvAccFut).mgr.SettleHost().Tick(rt.w.ms(closeDay + " 08:30")); err != nil {
			t.Fatal(err)
		}
	}
	rt.env.deps.Clock.SetTimeMS(rt.w.ms(closeDay + " 13:30")) // the venue and the data feed share this clock
	r.bar(closeDay+" 13:00", 5000, nil)
	r.bar(closeDay+" 14:00", 5000, func(job *strat.StratJob) {
		// by order id: the minimum holding time of a bulk exit is measured against the wall clock, the fake
		// venue's clock runs ahead of it
		for _, od := range fvOpenOrders(rt, fvAccFut) {
			if err := engine.Of(job).SubmitExit(&strat.ExitReq{Tag: "all", OrderID: od.ID}); err != nil {
				t.Fatalf("close: %v", err.Short())
			}
		}
	})
	fvEventually(t, "the close", func() bool { return len(r.fut.createLog()) == 2 })

	got := r.fut.createLog()
	if len(got) != 2 {
		t.Fatalf("orders: %+v", got)
	}
	for i, want := range []struct{ side, offset, posSide string }{
		{"buy", "open", banexg.PosSideLong},
		{"sell", wantOffset, banexg.PosSideLong},
	} {
		if got[i].Side != want.side || got[i].Offset != want.offset || got[i].PosSide != want.posSide {
			t.Fatalf("order %d: want %+v, got %+v", i, want, got[i])
		}
	}
	if r.fut.position("ag2404") != 0 {
		t.Fatalf("venue position after the closes: %v (refusals: %v)", r.fut.position("ag2404"), r.fut.refusals)
	}
}

// The fake venue itself models today/yesterday per side and refuses a wrong flag, so the test above proves the
// offsets are right rather than accepted by a lenient venue.
func TestFakeVenueRefusesWrongHedgedOffsets(t *testing.T) {
	now := int64(1_898_000_000_000)
	v := newFVVenue("fv-x", "CNY", 1e6, func() int64 { return now })
	v.setPrice("ag2404", 5000)
	v.markHedged("ag2404")
	create := func(side string, amount float64, offset, posSide string) error {
		params := map[string]any{banexg.ParamClientOrderId: "c" + side + offset}
		if offset != "" {
			params[banexg.ParamOffset] = offset
		}
		if posSide != "" {
			params[banexg.ParamPositionSide] = posSide
		}
		params[banexg.ParamClientOrderId] = params[banexg.ParamClientOrderId].(string) + posSide
		_, err := v.CreateOrder("ag2404", "market", side, amount, 0, params)
		if err != nil {
			return err
		}
		return nil
	}
	if err := create("buy", 2, "", ""); err == nil {
		t.Fatal("an order without an offset must be refused on a two-sided instrument")
	}
	if err := create("buy", 2, "open", banexg.PosSideShort); err == nil {
		t.Fatal("a buy-open on the short side must be refused")
	}
	if err := create("buy", 2, "open", banexg.PosSideLong); err != nil {
		t.Fatalf("buy open long: %v", err)
	}
	if err := create("sell", 3, "close_today", banexg.PosSideLong); err == nil {
		t.Fatal("closing more than today's quantity must be refused")
	}
	if err := create("sell", 1, "close_yesterday", banexg.PosSideLong); err == nil {
		t.Fatal("nothing is yesterday's yet: close_yesterday must be refused")
	}
	if err := create("sell", 1, "close_today", banexg.PosSideShort); err == nil {
		t.Fatal("a sell-close on the short side must be refused")
	}
	if err := create("sell", 1, "close_today", banexg.PosSideLong); err != nil {
		t.Fatalf("close today: %v", err)
	}
	now += 24 * 3600 * 1000 // the next trading day: what is left is yesterday's
	if err := create("sell", 1, "close_today", banexg.PosSideLong); err == nil {
		t.Fatal("after the day roll nothing is today's")
	}
	if err := create("sell", 1, "close_yesterday", banexg.PosSideLong); err != nil {
		t.Fatalf("close yesterday: %v", err)
	}
	if v.long["ag2404"] != 0 {
		t.Fatalf("long book: %v", v.long["ag2404"])
	}
}
