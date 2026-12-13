package faccount

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/factor/backtest"
	fstore "github.com/banbox/banbot/factor/store"
)

func TerminalRecord(r fstore.VersionRecord, now int64) (backtest.TerminalSettlement, error) {
	value, ok := r.Series.Values["terminal_cash_value"].(string)
	if !ok {
		return backtest.TerminalSettlement{}, errors.New("runner: terminal cash value must be an explicit decimal string")
	}
	cash, err := dnum.NewFromString(value)
	if err != nil {
		return backtest.TerminalSettlement{}, err
	}
	if r.Series.Source == "" || r.SourceVersion == "" || r.Series.TimeFrame != "event" || r.Series.TimeMS != r.EventTime || r.Series.Sid <= 0 || cash.IsNegative() || r.EventTime <= 0 || r.AvailableAt < r.EventTime || r.IngestedAt < r.AvailableAt || now < r.IngestedAt {
		return backtest.TerminalSettlement{}, errors.New("runner: terminal event not observable or invalid chronology")
	}
	return backtest.TerminalSettlement{Source: r.Series.Source, SourceVersion: r.SourceVersion, SID: r.Series.Sid, CashValue: cash, EventMS: r.EventTime, PublishedMS: r.AvailableAt, ReceivedMS: r.IngestedAt}, nil
}
func (s *AccountSink) ObserveTerminalSettlementRecord(ctx context.Context, r fstore.VersionRecord, now int64) error {
	e, err := TerminalRecord(r, now)
	if err != nil {
		return err
	}
	i, ok := s.Instruments[e.SID]
	if !ok || s.Paper == nil {
		return errors.New("runner: terminal settlement needs declared paper instrument")
	}
	_, err = s.Account.ApplyTerminalSettlement(account.TerminalSettlement{Source: e.Source, SourceVersion: e.SourceVersion, Instrument: i, CashValue: e.CashValue, EventMS: e.EventMS, PublishedMS: e.PublishedMS, ReceivedMS: e.ReceivedMS, AtMS: now})
	return err
}

// TerminalQuoteExempt reports whether committed account evidence settled sid's terminal instrument, which
// releases a zero allocation's quote requirement.
func (s *AccountSink) TerminalQuoteExempt(ctx context.Context, sid int32, zero bool) (bool, error) {
	i, ok := s.Instruments[sid]
	if !ok {
		return false, nil
	}
	done, err := s.application().TerminalSettled(ctx, i)
	if err != nil || !done {
		return false, err
	}
	if !zero {
		return false, errors.New("runner: target resurrects terminal instrument")
	}
	return true, nil
}
