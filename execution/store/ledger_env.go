package store

import (
	"github.com/banbox/banbot/execution/ledger"
)

// UseEnv injects the account layer's environment into the store. It is set once by the account layer before
// the store serves fills; a store without one values nothing in another currency and has no calendars or marks.
func (s *Store) UseEnv(env *ledger.LedgerEnv) {
	s.boundMu.Lock()
	s.env = env
	s.boundMu.Unlock()
}

// Env returns the store's environment; a store nobody injected one into gets an empty environment on first use.
func (s *Store) Env() *ledger.LedgerEnv {
	s.boundMu.RLock()
	env := s.env
	s.boundMu.RUnlock()
	if env != nil {
		return env
	}
	s.boundMu.Lock()
	defer s.boundMu.Unlock()
	if s.env == nil {
		s.env = ledger.NewLedgerEnv()
	}
	return s.env
}
