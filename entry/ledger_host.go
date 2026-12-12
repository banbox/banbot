package entry

import (
	"context"
	"time"

	"github.com/banbox/banbot/execution"
)

type ledgerHost = execution.SettleHost

var newLedgerHost = execution.NewSettleHost

// hubClockSender names the Hub's own wall-clock host in the account's settle status.
const hubClockSender = "hub-clock"

// hubClockLag is how far the Hub's wall-clock host runs behind the clock: the strategy processes that have the
// bars (settlement prices of the daily marks) emit the day's events first, the clock only fills in when none did.
const hubClockLag = 15 * time.Minute

// ledgerSink applies a book event to an account's ledger inside the account's serial section: the same apply
// path (SharedAccountBorrow.ApplySettle) the events of the strategy processes take through `/v1/settle-event`.
func ledgerSink(ctx context.Context, account *execution.SharedAccount) func(execution.BookEvent) error {
	return func(event execution.BookEvent) error {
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
func ruleBoundUnits(units []execution.BanexgInstrument) []execution.Instrument {
	var bound []execution.Instrument
	for _, unit := range units {
		if unit.Instrument.RuleBound() && unit.Instrument.Rules != nil {
			bound = append(bound, unit.Instrument)
		}
	}
	return bound
}

// ledgerSource reads the settlement state a restarted host resumes from (rolled days, unpaid receivables) from an
// account's store, inside the account's serial section.
func ledgerSource(ctx context.Context, account *execution.SharedAccount) execution.SettleSource {
	return execution.StoreSettleSource(ctx, func(fn func(*execution.Store) error) error {
		borrow := account.Borrow()
		defer borrow.Release()
		return borrow.WithState(func(state *execution.SharedAccount) error { return fn(state.Store()) })
	})
}
