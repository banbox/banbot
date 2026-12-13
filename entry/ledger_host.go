package entry

import (
	"context"
	"time"

	accountpkg "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
)

type ledgerHost = venue.SettleHost

var newLedgerHost = venue.NewSettleHost

// hubClockSender names the Hub's own wall-clock host in the account's settle status.
const hubClockSender = "hub-clock"

// hubClockLag is how far the Hub's wall-clock host runs behind the clock: the strategy processes that have the
// bars (settlement prices of the daily marks) emit the day's events first, the clock only fills in when none did.
const hubClockLag = 15 * time.Minute

// ledgerSink applies a book event to an account's ledger inside the account's serial section: the same apply
// path (SharedAccountBorrow.ApplySettle) the events of the strategy processes take through `/v1/settle-event`.
func ledgerSink(ctx context.Context, account *accountpkg.SharedAccount) func(ledger.BookEvent) error {
	return func(event ledger.BookEvent) error {
		borrow := account.Borrow()
		defer borrow.Release()
		out, err := borrow.ApplySettle(ctx, hubClockSender, event)
		if err != nil {
			return err
		}
		return out.Err()
	}
}

// ruleBoundUnits are the rule-derived descriptors among an account's instruments: what its store binds
// (Store.BindInstruments) before the adapter is bound.
func ruleBoundUnits(units []venue.BanexgInstrument) []ledger.Instrument {
	var bound []ledger.Instrument
	for _, unit := range units {
		if unit.Instrument.RuleBound() && unit.Instrument.Rules != nil {
			bound = append(bound, unit.Instrument)
		}
	}
	return bound
}

// ledgerSource reads the settlement state a restarted host resumes from (rolled days, unpaid receivables) from an
// account's store, inside the account's serial section.
func ledgerSource(ctx context.Context, account *accountpkg.SharedAccount) accountpkg.SettleSource {
	return venue.StoreSettleSource(ctx, func(fn func(*store.Store) error) error {
		borrow := account.Borrow()
		defer borrow.Release()
		return borrow.WithState(func(state *accountpkg.SharedAccount) error { return fn(state.Store()) })
	})
}
