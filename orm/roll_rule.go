package orm

import (
	"fmt"
	"strings"
)

// Kinds of roll rules.
const (
	RollKindLead     = "lead"     // the contract that leads in volume and open interest is traded
	RollKindCalendar = "calendar" // the rank-th nearest unexpired contract is traded
	RollKindVenue    = "venue"    // the venue names the main contract, see SyncRollTableFromVenue
)

// Reasons of a RollSwitch.
const (
	RollReasonInitial = "initial"
	RollReasonLead    = "lead"
	RollReasonExpiry  = "expiry"
	RollReasonExpired = "expired"
)

// RollRule configures how a roll table is derived. The zero value is the default rule.
type RollRule struct {
	Kind     string // RollKindLead (default, "lead"), RollKindCalendar ("calendar"), RollKindVenue ("venue")
	Rank     int    // 1 = dominant / front (default), 2 = second dominant / second nearest expiry, ...
	LeadDays int    // lead kind: trading days another contract must lead in BOTH volume and open interest before the switch (default 1)
	// ExpiryDays is 0 = off. > 0: also roll when the held contract is within N trading days of its expiry (to the
	// best remaining contract that expires later).
	ExpiryDays int
}

// ParseRollKind maps a kind name to RollKindLead / RollKindCalendar / RollKindVenue. "" is the default, lead.
func ParseRollKind(s string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", RollKindLead:
		return RollKindLead, nil
	case RollKindCalendar:
		return RollKindCalendar, nil
	case RollKindVenue:
		return RollKindVenue, nil
	}
	return "", fmt.Errorf("invalid roll kind %q, use %q, %q or %q", s, RollKindLead, RollKindCalendar, RollKindVenue)
}

// normalized returns the rule with defaults filled in, or an error for an invalid kind or negative numbers.
func (r RollRule) Normalized() (RollRule, error) {
	kind, err := ParseRollKind(r.Kind)
	if err != nil {
		return r, err
	}
	r.Kind = kind
	if r.Rank < 0 || r.LeadDays < 0 || r.ExpiryDays < 0 {
		return r, fmt.Errorf("invalid roll rule: rank, lead_days and expiry_days must not be negative: %+v", r)
	}
	if r.Rank == 0 {
		r.Rank = 1
	}
	if r.LeadDays == 0 {
		r.LeadDays = 1
	}
	return r, nil
}

// rollInsLess orders contracts by Expiry ascending (0 = unknown, last), then Symbol, then ID.
func RollInsLess(a, b *Instrument) bool {
	if a.Expiry != b.Expiry {
		if a.Expiry == 0 || b.Expiry == 0 {
			return b.Expiry == 0
		}
		return a.Expiry < b.Expiry
	}
	if a.Symbol != b.Symbol {
		return a.Symbol < b.Symbol
	}
	return a.ID < b.ID
}
