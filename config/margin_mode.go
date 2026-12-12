package config

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Margin modes of the contract positions of an account.
//
//	cross     all positions share the account's equity: free funds = equity - initial margin, unrealised profit
//	          counts, the account is liquidated as a whole (the default).
//	isolated  every position reserves its own margin from the account's cash: free funds = cash - reserved
//	          margins, unrealised profit does not count, a position loses at most its margin and is liquidated
//	          alone.
const (
	MarginCross    = "cross"
	MarginIsolated = "isolated"
)

// NormalizeMarginMode returns the canonical mode of a configured value ("" = cross) or an error for an unknown one.
func NormalizeMarginMode(v string) (string, error) {
	switch s := strings.ToLower(strings.TrimSpace(v)); s {
	case "", MarginCross:
		return MarginCross, nil
	case MarginIsolated:
		return MarginIsolated, nil
	default:
		return "", fmt.Errorf("unknown margin mode %q (use %s or %s)", v, MarginCross, MarginIsolated)
	}
}

// MarginModeOf is the margin mode of the contracts of market (a market label, "" = none) traded by account:
// markets.<market>.margin_mode, else accounts.<account>.margin_mode, else the root margin_mode, else cross.
// An unparsable value reads as cross (normalizeMarginModes rejects it at startup).
func (c *Config) MarginModeOf(account, market string) string {
	if c == nil {
		return MarginCross
	}
	return ResolveMarginMode(c.MarginMode, c.Accounts, c.Markets, account, market)
}

// ResolveMarginMode is MarginModeOf over explicit parts of a configuration (accounts may be a runtime copy).
func ResolveMarginMode(root string, accounts map[string]*AccountConfig, markets map[string]*MarketConfig, account, market string) string {
	mode, _ := resolveMarginMode(root, accounts, markets, account, market)
	return mode
}

// ExplicitMarginMode is the margin mode when some level of the configuration sets one, with set = true; an
// unset configuration reports cross with set = false (live trading then leaves the venue's setting untouched).
func (c *Config) ExplicitMarginMode(account, market string) (mode string, set bool) {
	if c == nil {
		return MarginCross, false
	}
	return resolveMarginMode(c.MarginMode, c.Accounts, c.Markets, account, market)
}

func resolveMarginMode(root string, accounts map[string]*AccountConfig, markets map[string]*MarketConfig, account, market string) (string, bool) {
	if m := markets[market]; m != nil && strings.TrimSpace(m.MarginMode) != "" {
		v, _ := NormalizeMarginMode(m.MarginMode)
		return orCross(v), true
	}
	if a := accounts[account]; a != nil && strings.TrimSpace(a.MarginMode) != "" {
		v, _ := NormalizeMarginMode(a.MarginMode)
		return orCross(v), true
	}
	if strings.TrimSpace(root) != "" {
		v, _ := NormalizeMarginMode(root)
		return orCross(v), true
	}
	return MarginCross, false
}

func orCross(v string) string {
	if v == "" {
		return MarginCross
	}
	return v
}

// normalizeMarginModes canonicalises every margin_mode of the configuration and rejects unknown values.
func (c *Config) normalizeMarginModes() error {
	var err error
	// an unset mode stays empty (cross): the dumped configuration and its hash do not change
	if c.MarginMode != "" {
		if c.MarginMode, err = NormalizeMarginMode(c.MarginMode); err != nil {
			return fmt.Errorf("margin_mode: %w", err)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(c.Accounts)) {
		if a := c.Accounts[name]; a != nil && a.MarginMode != "" {
			if a.MarginMode, err = NormalizeMarginMode(a.MarginMode); err != nil {
				return fmt.Errorf("accounts.%s.margin_mode: %w", name, err)
			}
		}
	}
	for _, label := range slices.Sorted(maps.Keys(c.Markets)) {
		if m := c.Markets[label]; m != nil && m.MarginMode != "" {
			if m.MarginMode, err = NormalizeMarginMode(m.MarginMode); err != nil {
				return fmt.Errorf("markets.%s.margin_mode: %w", label, err)
			}
		}
	}
	return nil
}
