package entry

import (
	"context"

	"github.com/banbox/banbot/execution"
)

type ledgerHost = execution.SettleHost

var newLedgerHost = execution.NewSettleHost

// ledgerSink applies a book event to an account's store inside the account's serial section.
func ledgerSink(ctx context.Context, account *execution.SharedAccount) func(execution.BookEvent) error {
	return func(event execution.BookEvent) error {
		borrow := account.Borrow()
		defer borrow.Release()
		return borrow.WithState(func(state *execution.SharedAccount) error {
			_, err := state.Store().ApplyBookEvent(ctx, event)
			return err
		})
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
