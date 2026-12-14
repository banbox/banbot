package readmodel

import (
	"fmt"
	"sync"

	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
)

// ProfileView is the read-only default layer of an embedded rule profile: its description, time zone and the
// trading mode of each session kind. Rule layers of the profile may refine rules per instrument; this is the
// profile default. The clock times of the sessions are not in the profile, they come from the calendar
// (CalendarInfo.Schedule, CalendarDay.Sessions).
type ProfileView struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Timezone    string          `json:"timezone"`
	Sessions    []SessionPolicy `json:"sessions"` // "default" first, then by kind
	// Capabilities is the static declaration of the profile (null for a profile that declares none).
	Capabilities *Capabilities `json:"capabilities"`
}

// Capabilities declares what the engine supports for the markets of a profile, with the evidence for it. It is
// read from the profile's `capabilities` block, the single source of truth; Maturity is derived from Evidence:
// verified (an end-to-end or equivalence test runs the market), rules_verified (only rule values are pinned by
// tests) or declared (no tests).
type Capabilities struct {
	AdjFactors   bool     `json:"adj_factors"`
	Continuous   bool     `json:"continuous"`
	Options      bool     `json:"options"`
	Fundamentals bool     `json:"fundamentals"`
	Maturity     string   `json:"maturity"`
	Evidence     Evidence `json:"evidence"`
}

// Evidence names the tests behind a maturity as "<package dir>:<TestName>"; the lists are never null.
type Evidence struct {
	E2E   []string `json:"e2e"`
	Rules []string `json:"rules"`
	// Paper names the tests that run the market through the paper (simulated venue) account path; they do not
	// change the maturity and do not cover a real broker's order placement.
	Paper []string `json:"paper"`
}

// ListProfiles describes every embedded rule profile, ordered by name.
func ListProfiles() ([]*ProfileView, error) {
	r, err := embeddedProfiles()
	if err != nil {
		return nil, fmt.Errorf("readmodel: load rule profiles: %w", err)
	}
	names := r.Profiles()
	out := make([]*ProfileView, 0, len(names))
	for _, name := range names {
		if v := profileView(r, name); v != nil {
			out = append(out, v)
		}
	}
	return out, nil
}

// SessionPolicy is the trading mode of one session kind under a profile.
type SessionPolicy struct {
	Kind string `json:"kind"` // default open_auc close_auc regular ...; "default" covers every unlisted kind
	Mode string `json:"mode"` // continuous auction closed
}

var embeddedProfiles = sync.OnceValues(profile.NewResolver)

// ProfileOf describes the embedded rule profile name. The error is the failure to load the embedded profiles;
// an unknown name is (nil, nil).
func ProfileOf(name string) (*ProfileView, error) {
	r, err := embeddedProfiles()
	if err != nil {
		return nil, fmt.Errorf("readmodel: load rule profiles: %w", err)
	}
	return profileView(r, name), nil
}

func profileView(r *rule.Resolver, name string) *ProfileView {
	info, ok := r.Profile(name)
	if !ok {
		return nil
	}
	v := &ProfileView{Name: info.Name, Description: info.Desc, Timezone: info.Timezone, Sessions: make([]SessionPolicy, 0, len(info.Sessions))}
	for _, s := range info.Sessions {
		v.Sessions = append(v.Sessions, SessionPolicy{Kind: s.Kind, Mode: s.Mode})
	}
	if c := info.Capabilities; c != nil {
		v.Capabilities = &Capabilities{AdjFactors: c.AdjFactors, Continuous: c.Continuous, Options: c.Options, Fundamentals: c.Fundamentals,
			Maturity: c.Maturity(), Evidence: Evidence{E2E: nonNil(c.Evidence.E2E), Rules: nonNil(c.Evidence.Rules), Paper: nonNil(c.Evidence.Paper)}}
	}
	return v
}
