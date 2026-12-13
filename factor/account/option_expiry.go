package faccount

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	fstore "github.com/banbox/banbot/factor/store"
)

// ObserveOptionExpiryRecord consumes an explicitly configured settlement
// source. SID identifies the option, EventTime is exact expiry, AvailableAt is
// fixing publication. Decimal-string fixing avoids binary float cash rounding.
func (s *AccountSink) ObserveOptionExpiryRecord(ctx context.Context, r fstore.VersionRecord, now int64) error {
	i, ok := s.Instruments[r.Series.Sid]
	if !ok || !i.IsOption() || s.Paper == nil {
		return errors.New("runner: expiry requires a declared paper cash option")
	}
	fixingString, ok := r.Series.Values["fixing"].(string)
	if !ok {
		return errors.New("runner: option fixing must be a decimal string")
	}
	fixing, err := dnum.NewFromString(fixingString)
	if err != nil {
		return err
	}
	if r.IngestedAt > now || r.AvailableAt > now {
		return errors.New("runner: option fixing not yet observable")
	}
	_, err = s.Account.ApplyOptionExpiry(account.OptionExpiry{Instrument: i, Fixing: fixing, FixingAtMS: r.EventTime, PublishedMS: r.AvailableAt, AtMS: now})
	return err
}

func (s *AccountSink) settledOption(ctx context.Context, i ledger.Instrument, now int64) (bool, error) {
	if done, err := s.application().TerminalSettled(ctx, i); err != nil || done {
		return done, err
	}
	if !i.IsOption() || now < i.Option.ExpiryMS {
		return false, nil
	}
	return s.application().OptionSettled(ctx, i)
}

// OptionQuoteExempt uses committed account settlement, never an elapsed clock
// or absent quote, to release a zero allocation's execution quote requirement.
// The serialized sink checks the same evidence again during admission.
func (s *AccountSink) OptionQuoteExempt(ctx context.Context, sid int32, zero bool, now int64) (bool, error) {
	i, ok := s.Instruments[sid]
	if !ok {
		return false, nil
	}
	settled, err := s.settledOption(ctx, i, now)
	if err != nil || !settled {
		return false, err
	}
	if !zero {
		return false, errors.New("runner: target attempts to resurrect settled option")
	}
	return true, nil
}
