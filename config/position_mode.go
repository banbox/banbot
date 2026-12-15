package config

import (
	"maps"
	"slices"
	"strings"
)

// Position-mode policies of an account (accounts.<name>.position_mode): which position mode of the exchange
// account the bot trades in. The venue's mode (hedge = two-sided, one-way = net) is a property of the exchange
// account; the policy says which one the start accepts, and a Dashboard action (or tool position-mode) switches the account to it on request
// (never automatically).
//
//	oneway  the account must be in one-way (net) mode; a hedge account fails the start (the default).
//	hedge   the account must be in hedge mode: the bot's long and short lots of one instrument map onto the
//	        venue's two sides, and every order carries its position side.
//	auto    trade in whatever mode the account is in, when the venue supports it.
const (
	PositionModeOneWay = "oneway"
	PositionModeHedge  = "hedge"
	PositionModeAuto   = "auto"
)

// NormalizePositionMode returns the canonical policy of a configured value ("" = oneway) or an error for an
// unknown one.
func NormalizePositionMode(v string) (string, error) {
	switch s := strings.ToLower(strings.TrimSpace(v)); s {
	case "", PositionModeOneWay, "one-way", "one_way", "net":
		return PositionModeOneWay, nil
	case PositionModeHedge, "dual", "two-sided":
		return PositionModeHedge, nil
	case PositionModeAuto:
		return PositionModeAuto, nil
	default:
		return "", invalidf("unknown position mode %q (use %s, %s or %s)", v, PositionModeOneWay, PositionModeHedge, PositionModeAuto)
	}
}

// PositionModeOf is the position-mode policy of an account; oneway when the account sets none or is unknown.
func (c *Config) PositionModeOf(account string) string {
	if c == nil {
		return PositionModeOneWay
	}
	if a := c.Accounts[account]; a != nil {
		if v, err := NormalizePositionMode(a.PositionMode); err == nil {
			return v
		}
	}
	return PositionModeOneWay
}

// normalizePositionModes canonicalises every accounts.<name>.position_mode and rejects unknown values. An unset
// policy stays empty: the dumped configuration and its hash do not change.
func (c *Config) normalizePositionModes() error {
	for _, name := range slices.Sorted(maps.Keys(c.Accounts)) {
		if a := c.Accounts[name]; a != nil && a.PositionMode != "" {
			mode, err := NormalizePositionMode(a.PositionMode)
			if err != nil {
				return invalidf("accounts.%s.position_mode: %w", name, err)
			}
			a.PositionMode = mode
		}
	}
	return nil
}
