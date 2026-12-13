package engine

import (
	"math"
	"reflect"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// BindAccountMetrics installs the runtime-owned account metrics reader once
// during composition, mirroring BindOrderProcessor.
func (s *State) BindAccountMetrics(owner any, account string, reader strat.FuncAccountMetrics) *errs.Error {
	value := reflect.ValueOf(owner)
	if !value.IsValid() || value.Kind() != reflect.Pointer || value.IsNil() || reader == nil {
		return errs.NewMsg(core.ErrBadConfig, "account metrics owner and callback are required")
	}
	s.runtimeBindMu.Lock()
	defer s.runtimeBindMu.Unlock()
	if s.accountMetrics == nil {
		s.accountMetrics = reader
		s.accountMetricsOwner = owner
		s.accountMetricsAccount = account
	} else if s.accountMetricsOwner != owner || s.accountMetricsAccount != account {
		return errs.NewMsg(core.ErrBadConfig, "strategy account metrics belongs to another runtime account registry")
	}
	return nil
}

// AccountMetricsBindingsMatch reports whether the state's account metrics
// reader is bound to the supplied owner and default account.
func (s *State) AccountMetricsBindingsMatch(owner any, account string) bool {
	if s == nil {
		return false
	}
	s.runtimeBindMu.Lock()
	defer s.runtimeBindMu.Unlock()
	return s.accountMetrics != nil && s.accountMetricsOwner == owner && s.accountMetricsAccount == account
}

// ObserveAccountEquity updates the High-Water Mark for account when equity is
// finite and positive, returning the resulting High-Water Mark.
func (s *State) ObserveAccountEquity(account string, equity float64) float64 {
	if s == nil {
		return 0
	}
	key := normalizeAccountPeakKey(account)
	s.accountMetricsMu.Lock()
	defer s.accountMetricsMu.Unlock()
	if s.accountPeakEquities == nil {
		s.accountPeakEquities = make(map[string]float64)
	}
	peak := s.accountPeakEquities[key]
	if isFinitePositive(equity) && equity > peak {
		peak = equity
		s.accountPeakEquities[key] = peak
	}
	return peak
}

// AccountPeakEquity returns the High-Water Mark recorded for account.
func (s *State) AccountPeakEquity(account string) float64 {
	if s == nil {
		return 0
	}
	key := normalizeAccountPeakKey(account)
	s.accountMetricsMu.Lock()
	peak := s.accountPeakEquities[key]
	s.accountMetricsMu.Unlock()
	return peak
}

func normalizeAccountPeakKey(account string) string {
	if account == "" {
		return "default"
	}
	return account
}

func isFinitePositive(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v > 0
}
