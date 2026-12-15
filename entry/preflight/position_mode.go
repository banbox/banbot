package preflight

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/config"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banexg"
)

// Codes of a PositionModeIssue. They are part of the `tool check-account` JSON (schema_version 3).
const (
	// IssueModeMismatch: the exchange account is in a position mode the account's position_mode policy does not
	// accept.
	IssueModeMismatch = "position_mode_mismatch"
	// IssueModeUnsupported: the account is in (or the policy asks for) hedge mode and the venue's adapter does
	// not declare that it trades a hedge account.
	IssueModeUnsupported = "position_mode_unsupported"
	// IssueModeUnknown: the venue declares position modes but did not report the account's mode.
	IssueModeUnknown = "position_mode_unknown"
)

// PositionModeIssue is why an account's position mode fails the start. It is typed so that a UI and an agent
// can act on it without parsing Message.
type PositionModeIssue struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	// Policy is accounts.<name>.position_mode (oneway, hedge or auto) and Reported the mode the exchange account
	// is in (hedge, oneway or "" when unknown).
	Policy   string `json:"policy"`
	Reported string `json:"reported,omitempty"`
	// SwitchTo is the mode that would satisfy the policy ("" when no switch can: policy auto, an unsupported
	// venue). Switchable says the venue's adapter can switch the account (the Dashboard action and `tool
	// position-mode`); a venue refuses the switch while the account holds positions or open orders.
	SwitchTo   string `json:"switch_to,omitempty"`
	Switchable bool   `json:"switchable"`
}

// normalizedPolicy is the canonical policy of a configured value; an unparsable value reads as oneway, the
// strictest one (config normalization rejects it at start).
func normalizedPolicy(policy string) string {
	mode, err := config.NormalizePositionMode(policy)
	if err != nil {
		return config.PositionModeOneWay
	}
	return mode
}

// PositionModeCheck is the outcome of the position-mode policy for one venue session.
type PositionModeCheck struct {
	// Applies is false for a session without position modes (spot, margin, options, venues that declare none
	// and report none): nothing is checked and Effective is "".
	Applies  bool
	Policy   string
	Reported string
	// Effective is the mode the account trades in: the reported mode when the policy accepts it, else "".
	Effective string
	Issue     *PositionModeIssue
}

// contractSession reports whether a market type has a position mode: the margined linear / inverse contracts.
func contractSession(marketType string) bool {
	switch marketType {
	case banexg.MarketLinear, banexg.MarketInverse, banexg.MarketSwap, banexg.MarketFuture:
		return true
	}
	return false
}

// EvaluatePositionMode is THE position-mode policy: the start gate of every live path (embedded and Hub), `tool
// check-account` and the Dashboard action all decide with it. policy is accounts.<name>.position_mode ("" =
// oneway), reported the mode the exchange account is in ("" = unknown), venue the session's exchange.
//
//   - policy oneway accepts a one-way account only; hedge accepts a hedge account only; auto accepts both.
//   - a hedge account is traded only when the venue declares it (banexg.PositionModeCaps.Hedge): the order path
//     then names the position side on every order. Otherwise it is refused with IssueModeUnsupported, whatever
//     the policy says.
//   - a venue that declares position modes but did not report the mode fails (IssueModeUnknown): the account
//     could be in either one, and an order of the wrong shape is refused by the venue.
func EvaluatePositionMode(policy, reported string, venue banexg.Venue) PositionModeCheck {
	policyMode := normalizedPolicy(policy)
	caps := exgvenue.PositionModeCaps(venue)
	check := PositionModeCheck{Policy: policyMode, Reported: reported}
	if reported == "" && !caps.Hedge {
		return check
	}
	check.Applies = true
	_, switchable := exgvenue.Capability[banexg.PositionModeSetter](venue)
	issue := func(code, switchTo, format string, args ...any) PositionModeCheck {
		check.Issue = &PositionModeIssue{Code: code, Message: fmt.Sprintf(format, args...), Policy: policyMode, Reported: reported, SwitchTo: switchTo, Switchable: switchable && switchTo != ""}
		return check
	}
	venueID := exgvenue.VenueID(venue)
	how := switchHint(switchable, caps)
	switch {
	case reported == "":
		return issue(IssueModeUnknown, "", "the position mode of the account is not reported by %s: it cannot be checked against position_mode %s", venueID, policyMode)
	case reported == banexg.PosModeHedge && !caps.Hedge:
		return issue(IssueModeUnsupported, banexg.PosModeOneWay, "the account is in hedge (dual-side) position mode and %s is not traded in it: %s", venueID, how(banexg.PosModeOneWay))
	case policyMode == config.PositionModeHedge && !caps.Hedge:
		return issue(IssueModeUnsupported, "", "position_mode hedge is not supported on %s: its adapter does not trade a hedge account", venueID)
	case policyMode == config.PositionModeOneWay && reported == banexg.PosModeHedge:
		return issue(IssueModeMismatch, banexg.PosModeOneWay, "the account is in hedge (dual-side) position mode but position_mode is oneway: %s, or set position_mode to hedge or auto", how(banexg.PosModeOneWay))
	case policyMode == config.PositionModeHedge && reported == banexg.PosModeOneWay:
		return issue(IssueModeMismatch, banexg.PosModeHedge, "the account is in one-way position mode but position_mode is hedge: %s, or set position_mode to oneway or auto", how(banexg.PosModeHedge))
	}
	check.Effective = reported
	return check
}

// switchHint says how to put the account into mode: where the switch is offered and what the venue needs.
func switchHint(switchable bool, caps banexg.PositionModeCaps) func(mode string) string {
	return func(mode string) string {
		name := "one-way"
		if mode == banexg.PosModeHedge {
			name = "hedge"
		}
		if !switchable {
			return "switch the account to " + name + " mode in the exchange's own settings (this adapter cannot switch it)"
		}
		needs := ""
		switch {
		case caps.SwitchNeedsFlat && caps.SwitchNeedsNoOrders:
			needs = "; the venue needs no open positions and no open orders"
		case caps.SwitchNeedsFlat:
			needs = "; the venue needs no open positions"
		case caps.SwitchNeedsNoOrders:
			needs = "; the venue needs no open orders"
		}
		return "switch the account to " + name + " mode with `bot tool position-mode --account <name> --set " + mode + "` or the Dashboard (Account > Position mode)" + needs
	}
}

// ReadPositionMode reads the position mode of the account from the venue (PositionModeFetcher, else the account
// access report). It returns "" with a nil error when the venue offers no way to read it.
func ReadPositionMode(ctx context.Context, exchange banexg.Venue, account string) (string, error) {
	if exchange == nil {
		return "", fmt.Errorf("exchange is not configured")
	}
	params := map[string]interface{}{banexg.ParamAccount: account}
	if ctx != nil {
		params[banexg.ParamContext] = ctx
	}
	if fetcher, ok := exgvenue.Capability[banexg.PositionModeFetcher](exchange); ok {
		mode, err := fetcher.FetchPositionMode(params)
		if err != nil {
			return "", err
		}
		return mode, nil
	}
	if fetcher, ok := exgvenue.Capability[banexg.AccountAccessFetcher](exchange); ok {
		access, err := fetcher.FetchAccountAccess(params)
		if err != nil {
			return "", err
		}
		if access != nil {
			return access.PosMode, nil
		}
	}
	return "", nil
}
