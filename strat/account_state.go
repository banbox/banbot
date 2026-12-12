package strat

import (
	"math"
	"reflect"
	"slices"
	"sync"

	"github.com/banbox/banbot/com"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// AccountMetrics holds the real-time equity, available balance/margin, and
// observed peak equity of one account in the runtime's pricing (fiat) currency.
// Valid reports whether an initialized wallet or execution ledger supplied the reading.
type AccountMetrics struct {
	Equity    float64
	Available float64
	Peak      float64
	Valid     bool
}

// FuncAccountMetrics reads the current account metrics for a job's account.
type FuncAccountMetrics = func(account string) AccountMetrics

// BindAccountMetrics installs the runtime-owned account metrics reader once
// during composition, mirroring BindOrderProcessor.
func (s *State) BindAccountMetrics(owner any, account string, reader FuncAccountMetrics) *errs.Error {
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

func (s *StratJob) effectiveAccountKey() string {
	if s == nil {
		return "default"
	}
	if s.Account != "" {
		return s.Account
	}
	if s.strategyState != nil {
		s.strategyState.runtimeBindMu.Lock()
		acc := s.strategyState.accountMetricsAccount
		if acc == "" {
			acc = s.strategyState.orderProcessorAccount
		}
		s.strategyState.runtimeBindMu.Unlock()
		if acc != "" {
			return acc
		}
		if def := runtimeDefaultAccountFor(s.strategyState); def != "" {
			return def
		}
	}
	return "default"
}

func (s *StratJob) readAccountMetrics() AccountMetrics {
	if s == nil {
		return AccountMetrics{}
	}
	acc := s.effectiveAccountKey()
	if s.strategyState != nil {
		state := s.strategyState
		state.runtimeBindMu.Lock()
		reader := state.accountMetrics
		state.runtimeBindMu.Unlock()
		if reader == nil {
			return AccountMetrics{}
		}
		return reader(acc)
	}
	// A job without a bound strategy state has no account reader.
	return AccountMetrics{}
}

func (s *StratJob) observePeakEquity(candidates ...float64) float64 {
	if s == nil {
		return 0
	}
	best := 0.0
	for _, v := range candidates {
		if isFinitePositive(v) && v > best {
			best = v
		}
	}
	acc := s.effectiveAccountKey()
	if s.strategyState != nil {
		return s.strategyState.ObserveAccountEquity(acc, best)
	}
	// Without a strategy state the High-Water Mark is tracked on the job itself.
	execState := s.executionState()
	execState.mu.Lock()
	if best > execState.peakEquity {
		execState.peakEquity = best
	}
	peak := execState.peakEquity
	execState.mu.Unlock()
	return peak
}

func (s *StratJob) currentPeakEquity(hint float64) float64 {
	peak := 0.0
	if isFinitePositive(hint) {
		peak = hint
	}
	if s == nil {
		return peak
	}
	acc := s.effectiveAccountKey()
	var stored float64
	if s.strategyState != nil {
		stored = s.strategyState.AccountPeakEquity(acc)
	} else {
		execState := s.executionState()
		execState.mu.Lock()
		stored = execState.peakEquity
		execState.mu.Unlock()
	}
	if stored > peak {
		peak = stored
	}
	return peak
}

func (s *StratJob) runtimeConfigAndAccounts() (*config.Config, map[string]*config.AccountConfig, *sync.RWMutex) {
	if s == nil {
		return nil, nil, nil
	}
	if s.Strat != nil {
		cfg := s.Strat.runtimeConfigFor(s)
		accounts, mu := s.Strat.runtimeAccountsFor(s)
		return cfg, accounts, mu
	}
	if s.strategyState != nil {
		return s.strategyState.ConfigView(), s.strategyState.runtimeAccounts, s.strategyState.runtimeAccountsMu
	}
	return nil, nil, nil
}

func (s *StratJob) coinFallbackPrice(coin string) float64 {
	if s != nil {
		if cfg, _, _ := s.runtimeConfigAndAccounts(); cfg != nil && slices.Contains(cfg.ParityCurrencies(), coin) {
			return 1
		}
	}
	if s != nil && s.runtimePrices != nil {
		if p := s.runtimePrices.GetCcyPriceAt(s.runtimeTimeMS(), coin, "", com.Day10MSecs); p > 0 {
			return p
		}
		if p := s.runtimePrices.GetCcyLastBarPrice(coin); p > 0 {
			return p
		}
	}
	if s != nil && s.Ins != nil && s.Env != nil {
		if s.Ins.Base == coin && s.runtimePrices != nil && s.runtimePrices.IsParityCurrency(s.Ins.Quote) {
			if c := s.Env.Close.Get(0); isFinitePositive(c) {
				return c
			}
		}
	}
	return -1
}

func (s *StratJob) fallbackAccountEquity() float64 {
	if s == nil {
		return core.AmtDust
	}
	cfg, accounts, accountsMu := s.runtimeConfigAndAccounts()
	var walletAmounts map[string]float64
	if cfg != nil {
		walletAmounts = cfg.WalletAmounts
	}
	var configTotal float64
	for coin, amt := range walletAmounts {
		if !isFinitePositive(amt) {
			continue
		}
		if px := s.coinFallbackPrice(coin); isFinitePositive(px) {
			configTotal += amt * px
		}
	}
	if isFinitePositive(configTotal) {
		return configTotal
	}
	var stake float64
	if s.Strat != nil {
		stake = s.Strat.GetStakeAmount(s)
	} else if cfg != nil {
		stake = runtimeStakeAmount(cfg, accounts, accountsMu, s.effectiveAccountKey())
	}
	if isFinitePositive(stake) {
		return stake
	}
	return core.AmtDust
}

// AccountEquity returns the real-time total equity (in pricing fiat currency,
// cash balance + unrealized PnL) of the account owning s. During warmup or
// before a wallet/ledger is initialized, it falls back to configured initial
// capital or GetStakeAmount(s) (and at minimum core.AmtDust), never
// panicking or returning 0/NaN/Inf.
func (s *StratJob) AccountEquity() float64 {
	if s == nil {
		return core.AmtDust
	}
	if s.IsWarmUpState() {
		return s.fallbackAccountEquity()
	}
	metrics := s.readAccountMetrics()
	if !metrics.Valid || math.IsNaN(metrics.Equity) || math.IsInf(metrics.Equity, 0) {
		return s.fallbackAccountEquity()
	}
	if metrics.Equity > 0 {
		s.observePeakEquity(metrics.Peak, metrics.Equity)
		return metrics.Equity
	}
	if s.currentPeakEquity(metrics.Peak) > 0 {
		// Initialized account whose equity depleted to <= 0: return a tiny positive
		// dust value so callers dividing by AccountEquity() never hit 0/NaN while
		// risk sizing stays below any minimum order.
		return core.AmtDust
	}
	return s.fallbackAccountEquity()
}

// AvailableBalance returns the current available balance / available margin of
// the account owning s in the pricing fiat currency.
func (s *StratJob) AvailableBalance() float64 {
	if s == nil {
		return 0
	}
	if s.IsWarmUpState() {
		return s.fallbackAccountEquity()
	}
	metrics := s.readAccountMetrics()
	if !metrics.Valid {
		if s.currentPeakEquity(0) == 0 {
			return s.fallbackAccountEquity()
		}
		return 0
	}
	if metrics.Equity <= 0 && metrics.Available <= 0 && s.currentPeakEquity(metrics.Peak) == 0 {
		return s.fallbackAccountEquity()
	}
	if math.IsNaN(metrics.Available) || math.IsInf(metrics.Available, 0) || metrics.Available <= 0 {
		return 0
	}
	return metrics.Available
}

// AccountDrawdown returns the current drawdown ratio in [0, 1] relative to the
// account's High-Water Mark since run start (0 when at peak or during warmup).
func (s *StratJob) AccountDrawdown() float64 {
	if s == nil || s.IsWarmUpState() {
		return 0
	}
	metrics := s.readAccountMetrics()
	if !metrics.Valid {
		return 0
	}
	peak := s.observePeakEquity(metrics.Peak, metrics.Equity)
	if !isFinitePositive(peak) {
		return 0
	}
	cur := metrics.Equity
	if math.IsNaN(cur) || math.IsInf(cur, -1) || cur < 0 {
		cur = 0
	} else if math.IsInf(cur, 1) {
		return 0
	}
	dd := (peak - cur) / peak
	if dd <= 0 || math.IsNaN(dd) {
		return 0
	}
	if dd > 1 {
		return 1
	}
	return dd
}

func (s *StratJob) effectiveMaxLeverage(req *EnterReq) float64 {
	if s == nil {
		return 1
	}
	if !s.Rules().AdjustableLeverage {
		return 1
	}
	if req != nil && isFinitePositive(req.Leverage) {
		return req.Leverage
	}
	cfg, accounts, accountsMu := s.runtimeConfigAndAccounts()
	accName := s.effectiveAccountKey()
	if cfg != nil {
		if accountsMu != nil {
			accountsMu.RLock()
			defer accountsMu.RUnlock()
		}
		if accounts == nil {
			accounts = cfg.Accounts
		}
		if acc := accounts[accName]; acc != nil && isFinitePositive(acc.Leverage) {
			return acc.Leverage
		}
		if isFinitePositive(cfg.Leverage) {
			return cfg.Leverage
		}
		return 1
	}
	return 1
}

// MarginMode is the margin mode of the job's instrument for its account: "isolated" (every position reserves its
// own margin, AvailableBalance = cash less reserved margins without unrealised profit, a position loses at most
// its margin) or "cross" (positions share the equity, AvailableBalance = equity less initial margin). It is
// config margin_mode (markets.<m> over accounts.<a> over the root, default cross). Fully paid instruments
// (spot, stocks) have no margin: "" is returned for them.
func (s *StratJob) MarginMode() string {
	if s == nil || s.Ins == nil {
		return ""
	}
	if rules := s.Rules(); rules.Known && !rules.Margined {
		return ""
	}
	cfg, accounts, accountsMu := s.runtimeConfigAndAccounts()
	if cfg == nil {
		return config.MarginCross
	}
	if accountsMu != nil {
		accountsMu.RLock()
		defer accountsMu.RUnlock()
	}
	if accounts == nil {
		accounts = cfg.Accounts
	}
	return config.ResolveMarginMode(cfg.MarginMode, accounts, cfg.Markets, s.effectiveAccountKey(), s.effectiveSymbols().MarketLabel(s.Ins))
}

func (s *StratJob) maxStakeAmount() float64 {
	if s == nil {
		return 0
	}
	cfg, accounts, accountsMu := s.runtimeConfigAndAccounts()
	accName := s.effectiveAccountKey()
	if cfg != nil {
		if accountsMu != nil {
			accountsMu.RLock()
			defer accountsMu.RUnlock()
		}
		if accounts == nil {
			accounts = cfg.Accounts
		}
		if acc, ok := accounts[accName]; ok && acc != nil && acc.MaxStakeAmt > 0 {
			return acc.MaxStakeAmt
		}
		if cfg.MaxStakeAmt > 0 {
			return cfg.MaxStakeAmt
		}
		return 0
	}
	return 0
}
