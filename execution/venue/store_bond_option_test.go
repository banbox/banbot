package venue

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/market/rule"
)

// A bond and an option survive the account store on both backends: their descriptors (bond terms, option
// payoff, exercise and delivery) are stored with the book, the accrued interest of a position and a coupon
// receivable declared with its accrued share restore exactly, and the events resume from the stored state.
func TestStoreBondAndOptionPersist(t *testing.T) {
	eachBackend(t, func(t *testing.T, memory bool) {
		patch := mustPatch(t, `{settlement: {coupon_record_days: 7}}`)
		note := treasuryNote(t, "UST4-2026", patch)
		under := bookInstrument(t, "AAPL", "us_stock", rule.Spec{Symbol: "AAPL", Scope: "XNAS", Asset: "stock", Kind: rule.KindSpot, Quote: "USD", Settle: "USD",
			Tick: 0.01, QtyStep: 1}, 2, func(is *ledger.InstrumentSpec) { is.Calendar = ledgerDay })
		call := &ledger.EuropeanOption{UnderlyingID: "AAPL", Right: "call", Strike: bd("100"), ExpiryMS: utcMS(t, "2024-03-15 20:00"),
			Exercise: ledger.ExerciseAmerican, Delivery: ledger.DeliveryPhysical, UnderlyingStressMax: bd("300")}
		option := bookInstrument(t, "AAPL-C100", "us_stock", rule.Spec{Symbol: "AAPL-C100", Scope: "XNAS", Asset: "stock", Kind: rule.KindOption, Quote: "USD", Settle: "USD",
			Multiplier: 100, Tick: 0.01, QtyStep: 1, Delivery: ledger.DeliveryPhysical, Exercise: ledger.ExerciseAmerican}, 2, func(is *ledger.InstrumentSpec) {
			is.Option, is.Calendar, is.ExpiryMS = call, ledgerDay, call.ExpiryMS
		})
		key := ledger.AccountKey{VenueSessionIdentity: "paper", Account: "bondopt", SettlementDomain: "USD"}
		ctx := context.Background()
		var path string
		open := func() *storepkg.Store {
			var s *storepkg.Store
			var err error
			if memory {
				s, err = storepkg.NewMemoryStore(key)
			} else {
				if path == "" {
					path = filepath.Join(t.TempDir(), "execution.db")
				}
				s, err = storepkg.OpenStore(path, key)
			}
			if err != nil {
				t.Fatal(err)
			}
			return s
		}
		store := open()
		if err := store.BindInstruments(note, under, option); err != nil {
			t.Fatal(err)
		}
		if _, err := store.ApplyCashEvent(ctx, ledger.CashEvent{ID: "initial", Kind: ledger.Reconciliation, AccountDelta: bd("500000"), Postings: []ledger.CashPosting{{Amount: bd("500000")}}}); err != nil {
			t.Fatal(err)
		}
		buy := func(id string, inst ledger.Instrument, steps int64, price string) {
			t.Helper()
			if _, err := store.ApplyExternalPosition(ctx, storepkg.ExternalPositionEvent{ID: id, Kind: ledger.ExternalCashChange, Instrument: storepkg.StripRules(inst), Side: ledger.Buy, Steps: steps, Price: bd(price), AtMS: utcMS(t, "2024-03-04 00:00")}); err != nil {
				t.Fatal(err)
			}
		}
		buy("note", note, 100000, "99.5")
		buy("call", option, 2, "3")
		// a coupon the pay date of which is after the record date is a receivable of the record date's holders
		split := ledger.BookEvent{ID: "cpn-split", Kind: ledger.EventCoupon, Instrument: note.ID, AtMS: utcMS(t, "2024-07-08 00:00"), PayAtMS: utcMS(t, "2024-07-15 00:00"), PerUnit: bd("0.02")}
		if applied, err := store.ApplyBookEvent(ctx, split); err != nil || !applied {
			t.Fatalf("declared coupon: %v %v", applied, err)
		}
		if applied, err := store.ApplyBookEvent(ctx, ledger.BookEvent{ID: "cpn-split-pay", Kind: ledger.EventCouponPay, Instrument: note.ID, AtMS: utcMS(t, "2024-07-15 00:00"), Ref: split.ID}); err != nil || !applied {
			t.Fatalf("coupon pay: %v %v", applied, err)
		}
		// the book holds the note with no coupon left to declare; the paid receivable is final
		if _, err := store.ApplyBookEvent(ctx, ledger.BookEvent{ID: "cpn-split-pay2", Kind: ledger.EventCouponPay, Instrument: note.ID, AtMS: utcMS(t, "2024-07-15 00:00"), Ref: split.ID}); err == nil {
			t.Fatal("a coupon paid twice")
		}
		coupon := ledger.BookEvent{ID: "cpn", Kind: ledger.EventCoupon, Instrument: note.ID, AtMS: utcMS(t, "2024-07-16 00:00"), PerUnit: bd("0.02")}
		if applied, err := store.ApplyBookEvent(ctx, coupon); err != nil || !applied {
			t.Fatalf("coupon: %v %v", applied, err)
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		if memory {
			return // a memory store has no second life
		}
		store = open()
		defer store.Close()
		if err := store.BookView(ctx, func(*ledger.Book) error { return nil }); !errors.Is(err, ledger.ErrRulesUnbound) {
			t.Fatalf("held rule-derived instruments without their rules: %v", err)
		}
		if err := store.BindInstruments(note, under, option); err != nil {
			t.Fatal(err)
		}
		if err := store.BookView(ctx, func(b *ledger.Book) error {
			n := b.Position(note.ID)
			if n.Long.Total() != 100000 || !n.Long.Cost.Equal(bd("99500")) {
				return fmt.Errorf("restored note %+v", n.Long)
			}
			if got := b.Insts[note.ID]; got.Bond == nil || *got.Bond != *note.Bond {
				return fmt.Errorf("bond terms lost: %+v", got.Bond)
			}
			if c := b.Position(option.ID); c.Long.Total() != 2 {
				return fmt.Errorf("restored option %+v", c.Long)
			}
			if got := b.Insts[option.ID]; got.Option == nil || got.Option.Exercise != ledger.ExerciseAmerican || got.Option.Delivery != ledger.DeliveryPhysical || !got.Option.Strike.Equal(bd("100")) {
				return fmt.Errorf("option facts lost: %+v", got.Option)
			}
			if !b.Position(note.ID).Income.Equal(bd("4000")) || !b.Cash("USD").Available.Equal(bd("500000").Sub(bd("99500")).Sub(bd("600")).Add(bd("4000"))) {
				return fmt.Errorf("restored income %s cash %s", b.Position(note.ID).Income, b.Cash("USD").Available)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if applied, err := store.ApplyBookEvent(ctx, coupon); err != nil || applied {
			t.Fatalf("replayed coupon after reopening: %v %v", applied, err)
		}
	})
}
