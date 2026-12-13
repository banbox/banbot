package account

import (
	"github.com/banbox/banbot/execution/ledger"
)

// AccountView reads the account's cash per currency and its positions from the ledger, valued with the ledger's
// marks and FX provider. Margin and the open profit of margined positions are the ledger's own (they depend on
// the leverage each position was opened with).
func (l *AccountLedger) AccountView() ledger.AccountView {
	view := l.book.AccountView(l, l.fx)
	balances := l.Balances()
	unmarked := map[string]bool{} // currencies with a position whose mark is missing: their margin is unknown
	for _, p := range view.Positions {
		if p.Mark == nil {
			unmarked[p.Currency] = true
		}
	}
	for i := range view.Cash {
		if bal, ok := balances[view.Cash[i].Currency]; ok && !unmarked[view.Cash[i].Currency] {
			margin := bal.Margin
			view.Cash[i].Margin = &margin
		}
	}
	for i := range view.Positions {
		if li := l.ByID[view.Positions[i].Instrument]; li != nil && li.Ins != nil {
			view.Positions[i].Symbol = li.Ins.Symbol
		}
	}
	return view
}

// AccountView is the ledger view of a simulated account (nil for a real account, whose money is the venue's
// balance report and which has no per-position ledger).
func (w *VenueBalances) AccountView() *ledger.AccountView {
	l := w.Ledger()
	if l == nil {
		return nil
	}
	w.refreshItems()
	view := l.AccountView()
	return &view
}
