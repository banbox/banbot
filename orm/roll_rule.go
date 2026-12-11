package orm

import (
	"fmt"
	"sort"
	"strings"
)

// Roll table of a continuous futures instrument.
//
// A continuous instrument is a catalog instrument with Combined=true, Kind=future and Product=<root>. It has no
// bars of its own: its adj_factors rows are the roll table, one AdjPoint per period (sub_id = the contract
// traded in the period, factor = cumulative backward price factor, share = 1), and reads stitch the bars of the
// named contracts (see getSeriesFieldsRawMode). Only ratio adjustment fits the factor model: at a roll from
// contract A to B decided with the closes cA and cB of the decision day, Factor_new = Factor_old * cA / cB.
//
// roll_rule.go: the rule and the catalog side. roll_derive.go: the pure derivation. roll_sync.go: the stored table.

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
func (r RollRule) normalized() (RollRule, error) {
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

// SetRollRules installs the function that tells the roll rule of a continuous instrument (the hook after a
// download reads it). nil removes it; without it every instrument uses RollRule{}.
func (c *Catalog) SetRollRules(fn func(ins *Instrument) RollRule) {
	if c == nil {
		return
	}
	if fn == nil {
		c.rollRules.Store(nil)
		return
	}
	c.rollRules.Store(&fn)
}

// RollRuleOf returns the roll rule of a continuous instrument: the installed function's answer, else the default.
func (c *Catalog) RollRuleOf(ins *Instrument) RollRule {
	if c == nil {
		return RollRule{}
	}
	if fn := c.rollRules.Load(); fn != nil && *fn != nil {
		return (*fn)(ins)
	}
	return RollRule{}
}

// ContractsOf returns the dated contracts of a continuous instrument: same Scope, Kind future, not combined, the
// same Product, ascending by Expiry (unknown expiry last) then Symbol. Contracts the catalog does not hold (deleted)
// are not listed.
func (c *Catalog) ContractsOf(cont *Instrument) []*Instrument {
	if c == nil || cont == nil || cont.Product == "" {
		return nil
	}
	var out []*Instrument
	c.mu.RLock()
	for _, ins := range c.idSymbols {
		if ins != nil && ins.Scope == cont.Scope && ins.Kind == KindFuture && !ins.Combined && ins.Product == cont.Product {
			out = append(out, ins)
		}
	}
	c.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return rollInsLess(out[i], out[j]) })
	return out
}

// continuousOf returns the continuous futures instruments a contract belongs to.
func (c *Catalog) continuousOf(contract *Instrument) []*Instrument {
	if c == nil || contract == nil || contract.Combined || contract.Kind != KindFuture || contract.Product == "" {
		return nil
	}
	var out []*Instrument
	c.mu.RLock()
	for _, ins := range c.idSymbols {
		if ins != nil && ins.Scope == contract.Scope && ins.Kind == KindFuture && ins.Combined && ins.Product == contract.Product {
			out = append(out, ins)
		}
	}
	c.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// rollInsLess orders contracts by Expiry ascending (0 = unknown, last), then Symbol, then ID.
func rollInsLess(a, b *Instrument) bool {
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
