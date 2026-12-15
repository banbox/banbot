package trader

import (
	"context"
	"errors"
	accountpkg "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banexg/errs"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg"
)

// fvModeSpecs is the crypto account in the given exchange position mode (Binance rules in the fake venue: a
// position side is refused in one-way mode, an order without it is refused in hedge mode, reduce-only is
// refused in hedge mode, a close cannot exceed the side it closes).
func fvModeSpecs(mode string) []fvAccountSpec {
	return []fvAccountSpec{{Name: fvAccCrypt, Venue: "fv-crypto", Currency: "USDT", Cash: 100_000, Symbols: []string{"BTC/USDT:USDT"}, Absence: true, PositionMode: mode}}
}

const fvBTCSym = "BTC/USDT:USDT"

func fvExitRate(t *testing.T, tag string, rate float64) func(*strat.StratJob) {
	return func(job *strat.StratJob) {
		if err := engine.Of(job).SubmitExit(&strat.ExitReq{Tag: tag, ExitRate: rate}); err != nil {
			t.Fatalf("exit %s: %v", tag, err.Short())
		}
	}
}

// Each position mode trades its own order shape on the same strategy calls: one-way carries no position side and
// reduces with reduce-only; hedge names the position side of every order and never sends reduce-only. Entry,
// partial close and full close all leave the venue flat and unrefused.
func TestLiveFakeVenuePositionModeOrderShapes(t *testing.T) {
	for _, mode := range []string{banexg.PosModeOneWay, banexg.PosModeHedge} {
		t.Run(mode, func(t *testing.T) {
			w := newFVWorld(t, fvModeSpecs(mode))
			w.setPrice(fvBTCSym, 100)
			rt := w.start()
			defer rt.Stop()
			venue := w.venues["fv-crypto"]

			fvBar(rt, fvBTCSym, "2030-03-06 09:00", 100, fvOpenLong(t, "btc", 2))
			fvEventually(t, "the entry", func() bool { return len(venue.createLog()) == 1 })
			fvBar(rt, fvBTCSym, "2030-03-06 10:00", 100, fvExitRate(t, "half", 0.5))
			fvEventually(t, "the partial close", func() bool { return len(venue.createLog()) == 2 })
			fvBar(rt, fvBTCSym, "2030-03-06 11:00", 100, fvExitRate(t, "rest", 1))
			fvEventually(t, "the full close", func() bool { return len(venue.createLog()) == 3 })

			wantSide := ""
			if mode == banexg.PosModeHedge {
				wantSide = banexg.PosSideLong
			}
			got := venue.createLog()
			for i, want := range []struct {
				side   string
				amount float64
				reduce bool
			}{{"buy", 2, false}, {"sell", 1, mode == banexg.PosModeOneWay}, {"sell", 1, mode == banexg.PosModeOneWay}} {
				if got[i].Side != want.side || got[i].Amount != want.amount || got[i].PosSide != wantSide || got[i].ReduceOnly != want.reduce {
					t.Fatalf("%s order %d: want %+v with position side %q, got %+v", mode, i, want, wantSide, got[i])
				}
			}
			if len(venue.refusals) != 0 || venue.position(fvBTCSym) != 0 {
				t.Fatalf("%s: venue refusals %v, position %v", mode, venue.refusals, venue.position(fvBTCSym))
			}
		})
	}
}

// A short entry and its close name the short side in hedge mode; the strategy's signed lots never need the
// opposite order to net itself on the venue.
func TestLiveFakeVenuePositionModeShortEntryAndClose(t *testing.T) {
	w := newFVWorld(t, fvModeSpecs(banexg.PosModeHedge))
	w.setPrice(fvBTCSym, 100)
	rt := w.start()
	defer rt.Stop()
	venue := w.venues["fv-crypto"]
	short := func(job *strat.StratJob) {
		if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "s", Short: true, Amount: 1}); err != nil {
			t.Fatalf("short: %v", err.Short())
		}
	}
	fvBar(rt, fvBTCSym, "2030-03-06 09:00", 100, short)
	fvEventually(t, "the short entry", func() bool { return len(venue.createLog()) == 1 })
	fvBar(rt, fvBTCSym, "2030-03-06 10:00", 100, fvExitRate(t, "cover", 1))
	fvEventually(t, "the cover", func() bool { return len(venue.createLog()) == 2 })
	got := venue.createLog()
	if got[0].Side != "sell" || got[0].PosSide != banexg.PosSideShort || got[1].Side != "buy" || got[1].PosSide != banexg.PosSideShort {
		t.Fatalf("short round trip: %+v", got)
	}
	if len(venue.refusals) != 0 {
		t.Fatalf("refusals: %v", venue.refusals)
	}
}

// A restart with an open position: the account reconciles it from the venue without sending an order, and the exit
// after the restart closes the same side. In hedge mode the venue holds the position on its own side; the ledger
// of the restarted process keeps it as that side.
func TestLiveFakeVenuePositionModeRestartRecoversOpenSide(t *testing.T) {
	for _, mode := range []string{banexg.PosModeOneWay, banexg.PosModeHedge} {
		t.Run(mode, func(t *testing.T) {
			w := newFVWorld(t, fvModeSpecs(mode))
			w.setPrice(fvBTCSym, 100)
			rt := w.start()
			venue := w.venues["fv-crypto"]
			fvBar(rt, fvBTCSym, "2030-03-06 09:00", 100, fvOpenLong(t, "btc", 2))
			fvEventually(t, "the entry", func() bool { return len(venue.createLog()) == 1 })
			fvWaitSnapshot(t, rt.account(fvAccCrypt), func(s ledger.AccountSnapshot) bool { return len(s.ActualPositions) == 1 })
			rt.Stop()

			rt2 := w.start()
			defer rt2.Stop()
			snap := fvWaitSnapshot(t, rt2.account(fvAccCrypt), func(s ledger.AccountSnapshot) bool { return len(s.ActualPositions) == 1 })
			if lot := snap.ActualPositions[0]; lot.SignedSteps != 20 {
				t.Fatalf("recovered position: %+v", lot)
			}
			if n := len(venue.createLog()); n != 1 {
				t.Fatalf("the restart sent orders: %d creates", n)
			}
			fvBar(rt2, fvBTCSym, "2030-03-06 10:00", 100, fvExitRate(t, "all", 1))
			fvEventually(t, "the close after the restart", func() bool { return len(venue.createLog()) == 2 })
			if len(venue.refusals) != 0 || venue.position(fvBTCSym) != 0 {
				t.Fatalf("%s: refusals %v, position %v", mode, venue.refusals, venue.position(fvBTCSym))
			}
			if got := venue.createLog()[1]; mode == banexg.PosModeHedge && got.PosSide != banexg.PosSideLong || mode == banexg.PosModeOneWay && got.PosSide != "" {
				t.Fatalf("the close after the restart: %+v", got)
			}
		})
	}
}

// A mismatch between the venue account and the instruments is refused by the venue and surfaces as a typed refusal:
// a net instrument on a hedge-mode account never reaches the venue's order book.
func TestLiveFakeVenueNetInstrumentOnHedgeAccountFailsClosed(t *testing.T) {
	w := newFVWorld(t, fvModeSpecs(""))
	w.setPrice(fvBTCSym, 100)
	v := w.venues["fv-crypto"]
	v.setAccountMode(banexg.PosModeHedge)
	_, err := v.CreateOrder(fvBTCSym, "market", "buy", 1, 0, map[string]any{banexg.ParamClientOrderId: "c1"})
	if err == nil || len(v.refusals) != 1 {
		t.Fatalf("an order without a position side on a hedge account must be refused: %v %v", err, v.refusals)
	}
	v.setAccountMode(banexg.PosModeOneWay)
	if _, err = v.CreateOrder(fvBTCSym, "market", "buy", 1, 0, map[string]any{banexg.ParamClientOrderId: "c2", banexg.ParamPositionSide: banexg.PosSideLong}); err == nil {
		t.Fatal("a position side on a one-way account must be refused")
	}
}

// The switch goes through the account's single writer and the venue's rules: allowed while flat (and read back),
// refused while the ledger holds a position (nothing reaches the venue), and a key without the permission is
// refused by the venue with a typed error and leaves the mode unchanged.
func TestLiveFakeVenuePositionModeSwitch(t *testing.T) {
	ctx := context.Background()
	w := newFVWorld(t, fvModeSpecs(banexg.PosModeOneWay))
	w.setPrice(fvBTCSym, 100)
	rt := w.start()
	defer rt.Stop()
	venue := w.venues["fv-crypto"]
	borrow := rt.account(fvAccCrypt).borrow

	mode, err := borrow.PositionMode(ctx)
	if err != nil || mode != banexg.PosModeOneWay {
		t.Fatalf("read: %q %v", mode, err)
	}
	// no permission: refused with a typed error, the mode is unchanged
	venue.denyModeSwitch = true
	_, err = borrow.SwitchPositionMode(ctx, banexg.PosModeHedge)
	var sdk *errs.Error
	if !errors.As(err, &sdk) || sdk.Code != errs.CodeForbidden {
		t.Fatalf("a key without permission: %v", err)
	}
	venue.denyModeSwitch = false
	if mode, _ = borrow.PositionMode(ctx); mode != banexg.PosModeOneWay {
		t.Fatalf("mode after a refused switch: %q", mode)
	}
	// an open position refuses before the venue is asked
	fvBar(rt, fvBTCSym, "2030-03-06 09:00", 100, fvOpenLong(t, "btc", 1))
	fvEventually(t, "the entry", func() bool { return len(venue.createLog()) == 1 })
	fvWaitSnapshot(t, rt.account(fvAccCrypt), func(s ledger.AccountSnapshot) bool { return len(s.ActualPositions) == 1 })
	if _, err = borrow.SwitchPositionMode(ctx, banexg.PosModeHedge); !errors.Is(err, accountpkg.ErrPositionModeBusy) {
		t.Fatalf("a switch with an open position: %v", err)
	}
	if mode, _ = borrow.PositionMode(ctx); mode != banexg.PosModeOneWay {
		t.Fatalf("mode after the refused switch: %q", mode)
	}
	// flat again: the switch is made and read back
	fvBar(rt, fvBTCSym, "2030-03-06 10:00", 100, fvExitRate(t, "all", 1))
	fvEventually(t, "the close", func() bool { return len(venue.createLog()) == 2 })
	fvWaitSnapshot(t, rt.account(fvAccCrypt), func(s ledger.AccountSnapshot) bool {
		for _, lot := range s.ActualPositions {
			if lot.Open() {
				return false
			}
		}
		return true
	})
	res, err := borrow.SwitchPositionMode(ctx, banexg.PosModeHedge)
	if err != nil || !res.Changed || res.Before != banexg.PosModeOneWay || res.After != banexg.PosModeHedge {
		t.Fatalf("the switch: %+v %v", res, err)
	}
	// switching to the mode the account is in changes nothing
	if res, err = borrow.SwitchPositionMode(ctx, banexg.PosModeHedge); err != nil || res.Changed {
		t.Fatalf("a no-op switch: %+v %v", res, err)
	}
}
