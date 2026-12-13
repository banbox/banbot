package account

import (
	"context"
	"errors"
	"fmt"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// ApplyBookEvent applies a ledger event to the account and, on a simulated account, to its venue, under the
// account's serialization: both change or neither does. See Store.ApplyBookEvent for the event kinds.
// Expiry and delisting take the terminal-settlement path of the account (ApplyTerminalSettlement /
// ApplyOptionExpiry).
func (b *SharedAccountBorrow) ApplyBookEvent(ev ledger.BookEvent) (bool, error) {
	if ev.Kind == ledger.EventExpiry || ev.Kind == ledger.EventDelist {
		return b.applyTerminalBookEvent(ev)
	}
	var applied bool
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ctx context.Context) error {
			commit := func(ctx context.Context) (bool, error) { return s.AccountStore.ApplyBookEvent(ctx, ev) }
			paper, simulated := AsSimulated(s.Opts.Adapter)
			if !simulated {
				var err error
				applied, err = commit(ctx)
				return err
			}
			var err error
			applied, err = paper.ApplyBookEventWith(ctx, ev, commit)
			return err
		})
	})
	if err == nil && applied {
		b.service.NotifyCommitted()
	}
	return applied && err == nil, err
}

func (b *SharedAccountBorrow) applyTerminalBookEvent(ev ledger.BookEvent) (bool, error) {
	var inst ledger.Instrument
	var simulated bool
	err := b.Use(func(s *SharedAccount) error {
		_, simulated = AsSimulated(s.Opts.Adapter)
		known, ok := s.AccountStore.BoundByID(ev.Instrument)
		if !ok {
			return fmt.Errorf("%w: %s (BindInstruments first)", ledger.ErrUnknownInstrument, ev.Instrument)
		}
		inst = known
		return nil
	})
	if err != nil {
		return false, err
	}
	if ev.Kind == ledger.EventExpiry && inst.Settlement().Delivery == "physical" {
		return false, ledger.Unsupported("physical delivery at expiry", inst.ID)
	}
	if !simulated {
		var applied bool
		err := b.Use(func(s *SharedAccount) error {
			return s.Owner.DoLocal(s.Owner.Token(), func(ctx context.Context) error {
				var err error
				applied, err = s.AccountStore.ApplyBookEvent(ctx, ev)
				return err
			})
		})
		if err == nil && applied {
			b.service.NotifyCommitted()
		}
		return applied && err == nil, err
	}
	if ev.Price.IsNegative() || ev.AtMS <= 0 {
		return false, errors.New("execution: settlement needs a non-negative price and a time")
	}
	if inst.IsOption() {
		if ev.Kind != ledger.EventExpiry {
			return false, ledger.Unsupported("delisting of an option (settle it with Expiry)", inst.ID)
		}
		return b.ApplyOptionExpiry(store.OptionExpiry{Instrument: store.StripRules(inst), Fixing: ev.Price, FixingAtMS: inst.Option.ExpiryMS, PublishedMS: ev.AtMS, AtMS: ev.AtMS})
	}
	if ev.Kind == ledger.EventExpiry {
		if !inst.IsDated() {
			return false, fmt.Errorf("%w: %s has no expiry", ledger.ErrNotApplicable, inst.ID)
		}
		if inst.ExpiryMS > 0 && ev.AtMS < inst.ExpiryMS {
			return false, errors.New("execution: expiry settlement before the contract's expiry")
		}
		if !ev.Price.IsPositive() {
			return false, errors.New("execution: expiry needs a final settlement price")
		}
	}
	return b.ApplyTerminalSettlement(store.TerminalSettlement{Source: "book-event", SourceVersion: ev.ID, Instrument: store.StripRules(inst),
		CashValue: ev.Price, EventMS: ev.AtMS, PublishedMS: ev.AtMS, ReceivedMS: ev.AtMS, AtMS: ev.AtMS})
}

// IsSimulated reports whether the account's venue is a paper venue.
func (b *SharedAccountBorrow) IsSimulated() bool {
	simulated := false
	_ = b.Use(func(s *SharedAccount) error {
		_, simulated = AsSimulated(s.Opts.Adapter)
		return nil
	})
	return simulated
}

// SetMarketState gives the account's paper venue the market state (price band, status, session) its fills of an
// instrument are guarded by (ledger.Instrument.GuardFill). A real venue has no simulated fills: the call is a
// no-op there. It runs in the account's serial section like every other write to the venue.
func (b *SharedAccountBorrow) SetMarketState(ctx context.Context, instrument string, state ledger.MarketState) error {
	return b.Use(func(s *SharedAccount) error {
		paper, simulated := AsSimulated(s.Opts.Adapter)
		if !simulated {
			return nil
		}
		return s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
			ownerCtx, done := JoinedOperationContext(ownerCtx, ctx)
			defer done()
			return paper.SetMarketState(ownerCtx, instrument, state)
		})
	})
}
