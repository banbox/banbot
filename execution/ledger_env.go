package execution

import (
	"context"
	"sync"

	"github.com/banbox/banbot/execution/dnum"
)

// LedgerEnv is the account layer's market ports for the ledger: FX rates that value other currencies in the
// base currency, trading calendars for the settlement date of bond trades, and the underlying marks short
// option admission and cash-settled exercise read. The Store holds no market data of its own: NewSharedAccount
// creates the environment, wires it from SharedExecutionOptions and registers the account's quote providers as
// instruments are bound; the Store only reads through the one reference it was given (Store.UseEnv). Every
// method is safe for concurrent use and a nil *LedgerEnv answers "unknown" (no rates, no calendar, no mark).
type LedgerEnv struct {
	mu    sync.RWMutex
	fx    FXRates
	cals  calendars
	marks map[string]MarkSource
}

// MarkSource is a quote provider of an account instrument.
type MarkSource func(ctx context.Context, id string, nowMS int64) (VisibleQuote, error)

// NewLedgerEnv returns an empty environment.
func NewLedgerEnv() *LedgerEnv { return &LedgerEnv{} }

// SetFX injects the rates that value other currencies in the account's base currency (the settlement domain).
// Without them an account holding another currency has no base-currency value.
func (e *LedgerEnv) SetFX(fx FXRates) {
	e.mu.Lock()
	e.fx = fx
	e.mu.Unlock()
}

// FX returns the injected rates (nil when none were).
func (e *LedgerEnv) FX() FXRates {
	if e == nil {
		return nil
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.fx
}

// SetCalendars gives the ledger the trading calendars it settles bond trades by: the accrued interest of a
// bond trade is counted to its settlement date (N trading days after the trade).
func (e *LedgerEnv) SetCalendars(src CalendarSource) { e.cals.set(src) }

// Calendars returns the calendar lookup of the environment.
func (e *LedgerEnv) Calendars() *calendars {
	if e == nil {
		return nil
	}
	return &e.cals
}

// BindMark registers the quote provider of an account instrument; the first registration wins.
func (e *LedgerEnv) BindMark(id string, quote MarkSource) {
	e.mu.Lock()
	if e.marks == nil {
		e.marks = map[string]MarkSource{}
	}
	if _, ok := e.marks[id]; !ok {
		e.marks[id] = quote
	}
	e.mu.Unlock()
}

// UnbindMark removes the provider of an instrument (the underlying becomes unavailable).
func (e *LedgerEnv) UnbindMark(id string) {
	e.mu.Lock()
	delete(e.marks, id)
	e.mu.Unlock()
}

// Mark is the midpoint of the instrument's current quote; ok is false when there is no provider, the quote is
// unavailable or it is crossed.
func (e *LedgerEnv) Mark(ctx context.Context, id string, nowMS int64) (dnum.Dec, bool) {
	if e == nil {
		return dnum.Zero, false
	}
	e.mu.RLock()
	quote := e.marks[id]
	e.mu.RUnlock()
	if quote == nil {
		return dnum.Zero, false
	}
	q, err := quote(ctx, id, nowMS)
	if err != nil || !q.Bid.IsPositive() || q.Ask.LessThan(q.Bid) {
		return dnum.Zero, false
	}
	return q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2)), true
}

// UseEnv injects the account layer's environment into the store. It is set once by the account layer before
// the store serves fills; a store without one values nothing in another currency and has no calendars or marks.
func (s *Store) UseEnv(env *LedgerEnv) {
	s.boundMu.Lock()
	s.env = env
	s.boundMu.Unlock()
}

// Env returns the store's environment; a store nobody injected one into gets an empty environment on first use.
func (s *Store) Env() *LedgerEnv {
	s.boundMu.RLock()
	env := s.env
	s.boundMu.RUnlock()
	if env != nil {
		return env
	}
	s.boundMu.Lock()
	defer s.boundMu.Unlock()
	if s.env == nil {
		s.env = NewLedgerEnv()
	}
	return s.env
}
