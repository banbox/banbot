package strat

import (
	"math"
	"slices"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/marketstate"
)

// AccountMetrics holds the real-time equity, available balance/margin, and
// observed peak equity of one account in the runtime's pricing (fiat) currency.
// Valid reports whether an initialized wallet or execution ledger supplied the reading.
type AccountMetrics struct {
	Equity    float64
	Available float64
	Peak      float64
	Valid     bool
	// Stale tells that the figures rest on a price older than the live freshness bound (or lack one): they can be
	// shown with PriceAtMS, and everything that sizes or admits from them fails closed.
	Stale bool
	// PriceAtMS is the time of the oldest price behind the figures, 0 when unknown.
	PriceAtMS int64
}

// FuncAccountMetrics reads the current account metrics for a job's account.
type FuncAccountMetrics = func(account string) AccountMetrics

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
	if h := s.host(); h != nil {
		if def := h.DefaultAccount(); def != "" {
			return def
		}
	}
	return "default"
}

func (s *StratJob) readAccountMetrics() AccountMetrics {
	if s == nil {
		return AccountMetrics{}
	}
	if h := s.host(); h != nil {
		return h.AccountMetrics(s.effectiveAccountKey())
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
	if h := s.host(); h != nil {
		return h.ObserveEquity(s.effectiveAccountKey(), best)
	}
	// Without a host the High-Water Mark is tracked on the job itself.
	execState := s.executionState()
	execState.Mu.Lock()
	if best > execState.peakEquity {
		execState.peakEquity = best
	}
	peak := execState.peakEquity
	execState.Mu.Unlock()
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
	var stored float64
	if h := s.host(); h != nil {
		stored = h.PeakEquity(s.effectiveAccountKey())
	} else {
		execState := s.executionState()
		execState.Mu.Lock()
		stored = execState.peakEquity
		execState.Mu.Unlock()
	}
	if stored > peak {
		peak = stored
	}
	return peak
}

func (s *StratJob) runtimeConfigAndAccounts() (*config.Config, *rtenv.AccountBook) {
	if s == nil {
		return nil, nil
	}
	if s.Strat != nil {
		return s.Strat.runtimeConfigFor(s), s.Strat.runtimeAccountsFor(s)
	}
	if h := s.host(); h != nil {
		return h.ConfigView(), h.AccountBook()
	}
	return nil, nil
}

func (s *StratJob) coinFallbackPrice(coin string) float64 {
	if s != nil {
		if cfg, _ := s.runtimeConfigAndAccounts(); cfg != nil && slices.Contains(cfg.ParityCurrencies(), coin) {
			return 1
		}
	}
	if s != nil && s.rtPrices() != nil {
		if p := s.rtPrices().GetCcyPriceAt(s.NowMS(), coin, "", marketstate.Day10MSecs); p > 0 {
			return p
		}
		if p := s.rtPrices().GetCcyLastBarPrice(coin); p > 0 {
			return p
		}
	}
	if s != nil && s.Ins != nil && s.Env != nil {
		if s.Ins.Base == coin && s.rtPrices() != nil && s.rtPrices().IsParityCurrency(s.Ins.Quote) {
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
	cfg, accounts := s.runtimeConfigAndAccounts()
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
		stake = runtimeStakeAmount(cfg, accounts, s.effectiveAccountKey())
	}
	if isFinitePositive(stake) {
		return stake
	}
	return core.AmtDust
}

// Equity returns the real-time total equity (in pricing fiat currency,
// cash balance + unrealized PnL) of the account owning s. During warmup or
// before a wallet/ledger is initialized, it falls back to configured initial
// capital or GetStakeAmount(s) (and at minimum core.AmtDust), never
// panicking or returning 0/NaN/Inf.
func (v JobWallet) Equity() float64 {
	s := v.j
	if s == nil {
		return core.AmtDust
	}
	if s.IsWarmUp() {
		return s.fallbackAccountEquity()
	}
	metrics := s.readAccountMetrics()
	if metrics.Stale {
		return core.AmtDust
	}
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

// Available returns the current available balance / available margin of
// the account owning s in the pricing fiat currency.
func (v JobWallet) Available() float64 {
	s := v.j
	if s == nil {
		return 0
	}
	if s.IsWarmUp() {
		return s.fallbackAccountEquity()
	}
	metrics := s.readAccountMetrics()
	if metrics.Stale {
		return 0
	}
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

// valueStale reports that the account cannot be valued from current prices, so that nothing may be sized from it.
func (v JobWallet) valueStale() bool {
	return v.j != nil && !v.j.IsWarmUp() && v.j.readAccountMetrics().Stale
}

// Drawdown returns the current drawdown ratio in [0, 1] relative to the
// account's High-Water Mark since run start (0 when at peak or during warmup).
func (v JobWallet) Drawdown() float64 {
	s := v.j
	if s == nil || s.IsWarmUp() {
		return 0
	}
	metrics := s.readAccountMetrics()
	if !metrics.Valid || metrics.Stale {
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
	if !s.Facts().Rules().AdjustableLeverage {
		return 1
	}
	if req != nil && isFinitePositive(req.Leverage) {
		return req.Leverage
	}
	cfg, book := s.runtimeConfigAndAccounts()
	accName := s.effectiveAccountKey()
	if cfg != nil {
		accounts := book.Map()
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
func (v JobWallet) MarginMode() string {
	s := v.j
	if s == nil || s.Ins == nil {
		return ""
	}
	if rules := s.Facts().Rules(); rules.Known && !rules.Margined {
		return ""
	}
	cfg, book := s.runtimeConfigAndAccounts()
	if cfg == nil {
		return config.MarginCross
	}
	accounts := book.Map()
	if accounts == nil {
		accounts = cfg.Accounts
	}
	return config.ResolveMarginMode(cfg.MarginMode, accounts, cfg.Markets, s.effectiveAccountKey(), s.effectiveSymbols().MarketLabel(s.Ins))
}

func (s *StratJob) maxStakeAmount() float64 {
	if s == nil {
		return 0
	}
	cfg, book := s.runtimeConfigAndAccounts()
	accName := s.effectiveAccountKey()
	if cfg != nil {
		accounts := book.Map()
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
