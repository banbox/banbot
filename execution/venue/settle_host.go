package venue

import (
	"context"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/market/calendar"
)

// SettleHost is the account-boundary settlement driver (execution/account); the venue package keeps the
// constructor that binds it to the venue's own instrument and paper types.
type SettleHost = account.SettleHost

// NewSettleHost tracks the rule-bound instruments of an account; paper is the account's simulated venue (nil for
// a real one).
func NewSettleHost(units []BanexgInstrument, calendars func(id string) (*calendar.Calendar, bool), paper *PaperAdapter, apply func(ledger.BookEvent) error) *SettleHost {
	us := make([]account.SettleUnit, len(units))
	for i, u := range units {
		us[i] = account.SettleUnit{Symbol: u.Symbol, Instrument: u.Instrument}
	}
	var sink account.MarketStateSink
	if paper != nil {
		sink = paper
	}
	return account.NewSettleHost(us, calendars, sink, apply)
}

// StoreSettleSource is account.StoreSettleSource.
func StoreSettleSource(ctx context.Context, withStore func(fn func(*store.Store) error) error) account.SettleSource {
	return account.StoreSettleSource(ctx, withStore)
}

// SettleWarnReceivableNoPayTime is account.SettleWarnReceivableNoPayTime.
const SettleWarnReceivableNoPayTime = account.SettleWarnReceivableNoPayTime
