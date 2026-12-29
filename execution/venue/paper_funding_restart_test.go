package venue

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/market/rule"
)

// durablePaperAccount opens a dry_run-like account: a SQLite store and a durable paper venue journaled in it.
// A new call with the same dir is a restart of the process.
func durablePaperAccount(t *testing.T, dir string, fresh bool, instruments ...ledger.Instrument) (*ruleAccount, func()) {
	t.Helper()
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(ledger.AccountKey{VenueSessionIdentity: "paper", Account: "funding", SettlementDomain: "USDT"})
	if err != nil {
		t.Fatal(err)
	}
	venue, err := NewDurablePaperAdapter(bd("10000"), dnum.Zero, dnum.Zero, PaperBidAsk)
	if err != nil {
		t.Fatal(err)
	}
	service, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{Adapter: venue, AuthoritativeSnapshot: true,
		StorePath: filepath.Join(dir, "execution.db"), SenderLeaseDir: filepath.Join(dir, "lease"), Instruments: instruments})
	if err != nil {
		t.Fatal(err)
	}
	borrow := service.Borrow()
	a := &ruleAccount{t: t, borrow: borrow, venue: venue, store: service.AccountStore, price: map[string]string{}, at: 1704160000000}
	closed := false
	stop := func() {
		if !closed {
			closed = true
			borrow.Release()
			registry.Close()
			service.Close()
		}
	}
	t.Cleanup(stop)
	if fresh {
		for _, event := range []ledger.CashEvent{{ID: "initial", Kind: ledger.Reconciliation, AccountDelta: bd("10000"), Postings: []ledger.CashPosting{{Amount: bd("10000")}}},
			{ID: "capital", Kind: ledger.CapitalTransfer, Postings: []ledger.CashPosting{{Strategy: "a", Amount: bd("5000")}, {Strategy: "b", Amount: bd("5000")}, {Amount: bd("-10000")}}}} {
			if _, err := a.store.ApplyCashEvent(context.Background(), event); err != nil {
				t.Fatal(err)
			}
		}
		if err := borrow.Reconcile("ready", 0); err != nil {
			t.Fatal(err)
		}
		limit := bd("100000000")
		if err := borrow.RegisterRiskPolicy("v1", ledger.PortfolioRisk{MarginRate: bd("0.2"), MaxAccountMargin: limit, MaxVirtualGross: limit, StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"a": limit, "b": limit}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := borrow.RegisterAccountQuotes(instruments, func(_ context.Context, id string, now int64) (ledger.VisibleQuote, error) {
		return a.quote(id, now), nil
	}, nil); err != nil {
		t.Fatal(err)
	}
	return a, stop
}

func usdmInstrument(t *testing.T) ledger.Instrument {
	spec := rule.Spec{Symbol: "BTC/USDT:USDT", Asset: "crypto", Kind: rule.KindPerp, Base: "BTC", Quote: "USDT",
		Settle: "USDT", Multiplier: 1, QtyStep: 0.001, Tick: 0.1}
	return bookInstrument(t, "btc", "crypto", spec, 8, func(is *ledger.InstrumentSpec) { is.Calendar = "24x7" })
}

// venueLedgerCash is the venue cash and the ledger's settled cash of a dry_run account.
func venueLedgerCash(t *testing.T, a *ruleAccount) (dnum.Dec, dnum.Dec) {
	t.Helper()
	venue, err := a.venue.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	local, err := a.borrow.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return bd(venue.Cash), local.AccountSettledCash
}

// A funding settlement of a dry_run account (the Hub's BookEvent path) whose rate x notional has more decimals
// than the settlement currency (any Binance USDT-M mark and rate) keeps venue and ledger equal to the digit,
// so the account keeps running and a restart reconciles.
func TestPaperFundingLongDecimalsSurviveRestart(t *testing.T) {
	cases := []struct {
		name string
		a, b int64 // strategy steps (+ long)
	}{
		{"one strategy", 7, 0},
		{"two strategies", 7, 3},
		{"offsetting strategies", 7, -3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			inst := usdmInstrument(t)
			a, stop := durablePaperAccount(t, dir, true, inst)
			if _, err := a.target("a", inst, tc.a, "51234.5"); err != nil {
				t.Fatal(err)
			}
			if tc.b != 0 {
				if _, err := a.target("b", inst, tc.b, "51234.5"); err != nil {
					t.Fatal(err)
				}
			}
			for n, at := range []int64{1709596800000, 1709625600000} {
				ev := ledger.BookEvent{ID: ledger.FundingEventID(inst.ID, at), Kind: ledger.EventFunding, AtMS: at, Instrument: inst.ID,
					Rate: dnum.NewFromFloat(0.00010000137 + float64(n)*1e-9), Price: dnum.NewFromFloat(51234.56789012)}
				a.event(ev)
				venue, ledgerCash := venueLedgerCash(t, a)
				if !venue.Equal(ledgerCash) {
					t.Fatalf("after funding %d: venue %s, ledger %s", n, venue, ledgerCash)
				}
			}
			a.at += 10
			if err := a.borrow.Reconcile("after-funding", a.at); err != nil {
				t.Fatal(err)
			}
			stop()
			again, _ := durablePaperAccount(t, dir, false, inst)
			again.at = a.at + 10
			if err := again.borrow.Reconcile("restart", again.at); err != nil {
				venue, ledgerCash := venueLedgerCash(t, again)
				t.Fatalf("restart: %v (venue %s, ledger %s)", err, venue, ledgerCash)
			}
		})
	}
}

// bookUnrounded books a funding settlement as earlier versions did: the venue rounds, the ledger does not. The
// account amount is rate x notional of the net position to every digit.
func bookUnrounded(t *testing.T, a *ruleAccount, inst ledger.Instrument, at int64, netSteps int64, extra string) {
	t.Helper()
	rate, mark := dnum.NewFromFloat(0.00010000137), dnum.NewFromFloat(51234.56789012)
	ev := ledger.BookEvent{ID: ledger.FundingEventID(inst.ID, at), Kind: ledger.EventFunding, AtMS: at, Instrument: inst.ID, Rate: rate, Price: mark}
	amount := inst.Notional(netSteps, mark).Mul(rate).Neg().Add(bd(extra))
	applied, err := a.venue.ApplyBookEventWith(context.Background(), ev, func(ctx context.Context) (bool, error) {
		return a.store.ApplyFunding(ctx, storepkg.FundingSettlement{ID: ev.ID, Instrument: storepkg.StripRules(inst), Mark: mark, Rate: rate, AccountAmount: amount, AtMS: at})
	})
	if err != nil || !applied {
		t.Fatal(applied, err)
	}
}

// A dry_run ledger persisted with unrounded funding reconciles again after the upgrade; a difference that is not
// rounding residue keeps freezing it.
func TestPaperFundingUnroundedLedgerRestatedOnRestart(t *testing.T) {
	for _, tc := range []struct {
		name, extra string
		repaired    bool
	}{{"residue", "0", true}, {"not rounding", "0.001", false}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			inst := usdmInstrument(t)
			a, stop := durablePaperAccount(t, dir, true, inst)
			if _, err := a.target("a", inst, 7, "51234.5"); err != nil {
				t.Fatal(err)
			}
			bookUnrounded(t, a, inst, 1709596800000, 7, "0")
			bookUnrounded(t, a, inst, 1709625600000, 7, tc.extra)
			venue, ledgerCash := venueLedgerCash(t, a)
			if venue.Equal(ledgerCash) {
				t.Fatalf("expected the old ledger to differ: %s", venue)
			}
			stop()
			again, _ := durablePaperAccount(t, dir, false, inst)
			again.at = a.at + 10
			err := again.borrow.Reconcile("restart", again.at)
			if !tc.repaired {
				if !errors.Is(err, account.ErrReconciliationCashMismatch) {
					t.Fatalf("expected a cash mismatch, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			venue, ledgerCash = venueLedgerCash(t, again)
			if !venue.Equal(ledgerCash) {
				t.Fatalf("venue %s, ledger %s", venue, ledgerCash)
			}
			again.settled(venue.String())
		})
	}
}

// Fills (rule fees, partial closes, netting between strategies) and funding on linear and inverse perpetuals
// leave venue and ledger cash equal to the digit after every step.
func TestPaperCashStaysExactThroughFillsAndFunding(t *testing.T) {
	linear := rule.Spec{Symbol: "BTC/USDT:USDT", Scope: "binance", Asset: "crypto", Kind: rule.KindPerp, Base: "BTC", Quote: "USDT", Settle: "USDT", Multiplier: 1, QtyStep: 0.001, Tick: 0.1, Taker: 0.0005, Maker: 0.0002}
	inverse := rule.Spec{Symbol: "BTC/USD:BTC", Scope: "binance", Asset: "crypto", Kind: rule.KindPerp, Base: "BTC", Quote: "USD", Settle: "BTC", Inverse: true, Multiplier: 100, QtyStep: 1, Tick: 0.1, Taker: 0.0005, Maker: 0.0002}
	for _, spec := range []rule.Spec{linear, inverse} {
		t.Run(spec.Settle, func(t *testing.T) {
			inst := bookInstrument(t, "btc", "crypto", spec, 8, nil)
			a := ruleServiceIn(t, false, spec.Settle, nil, inst)
			random := rand.New(rand.NewSource(1))
			held := map[ledger.StrategyID]int64{}
			for n := range 40 {
				strategy := []ledger.StrategyID{"a", "b"}[n%2]
				price := fmt.Sprintf("%d.%d", 30000+random.Intn(40000), random.Intn(10))
				held[strategy] = int64(random.Intn(21))
				if strategy == "b" {
					held[strategy] = -held[strategy]
				}
				if _, err := a.target(strategy, inst, held[strategy], price); err != nil {
					t.Fatal(err)
				}
				at := int64(1709596800000) + int64(n)*28800000
				ev := ledger.BookEvent{ID: ledger.FundingEventID(inst.ID, at), Kind: ledger.EventFunding, AtMS: at, Instrument: inst.ID,
					Rate: dnum.NewFromFloat((random.Float64() - 0.5) / 1000), Price: dnum.NewFromFloat(30000 + random.Float64()*40000)}
				a.event(ev)
				venue, ledgerCash := venueLedgerCash(t, a)
				if !venue.Equal(ledgerCash) {
					t.Fatalf("step %d: venue %s, ledger %s", n, venue, ledgerCash)
				}
				a.settled(ledgerCash.String())
			}
		})
	}
}
