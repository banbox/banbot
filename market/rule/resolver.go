package rule

import (
	"fmt"
	"sort"
	"sync"
)

// Key identifies a resolved rule set: an instrument under a profile.
type Key struct{ Profile, Scope, Symbol string }

// Resolver owns a set of profiles and the rule sets compiled from them. It holds no
// package-level state; all methods are safe for concurrent use. A *RuleSet it returns is
// immutable and stays valid after later Load calls, so callers index rule sets by their own
// instrument id once and read them without going through the resolver.
type Resolver struct {
	mu       sync.RWMutex
	profiles map[string]*profile
	cache    map[Key]*RuleSet
}

// NewEmptyResolver returns a resolver without any profile.
func NewEmptyResolver() *Resolver {
	return &Resolver{profiles: map[string]*profile{}, cache: map[Key]*RuleSet{}}
}

// Load adds one parsed profile document (package market/rule/profile reads them from YAML). A document naming an
// existing profile is an overlay: its default merges over the existing one and its rules are appended, winning
// over earlier rules of the same specificity. With "extends", the document instead defines its profile as a
// copy of the named base plus its own content. Rule sets resolved earlier are dropped from the cache; pointers
// already handed out keep their old rules.
func (r *Resolver) Load(f *ProfileDoc) error {
	if err := validateDoc(f); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	base := r.profiles[f.Name]
	if f.Extends != "" {
		if base = r.profiles[f.Extends]; base == nil {
			return fmt.Errorf("rule: profile %q extends unknown profile %q", f.Name, f.Extends)
		}
	}
	p, err := expandDoc(f, base)
	if err != nil {
		return err
	}
	r.profiles[f.Name] = p
	r.cache = map[Key]*RuleSet{}
	return nil
}

// Profiles lists the loaded profile names in order.
func (r *Resolver) Profiles() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.profiles))
	for n := range r.profiles {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// SessionPolicy is the trading mode a profile gives one session kind (open_auc, close_auc, regular, ...). Mode is
// continuous, auction or closed. Kind "default" covers every kind not listed.
type SessionPolicy struct{ Kind, Mode string }

// ProfileInfo is an immutable, read-only description of one profile's default layer: its name, description, time
// zone and per-session trading modes. Rule layers of the profile may refine rules per instrument (through
// Resolve and RuleSet), so this is the profile default, not the rules of a particular instrument. The clock times
// of sessions are not part of a profile; they come from the trading calendar.
type ProfileInfo struct {
	Name, Desc, Timezone string
	Sessions             []SessionPolicy // "default" first, then by kind
	Capabilities         *Capabilities   // nil when the profile declares none
}

// Profile returns a copy of the default-layer description of the named profile; false when it is not loaded.
func (r *Resolver) Profile(name string) (ProfileInfo, bool) {
	r.mu.RLock()
	p := r.profiles[name]
	r.mu.RUnlock()
	if p == nil {
		return ProfileInfo{}, false
	}
	info := ProfileInfo{Name: p.name, Desc: p.desc, Timezone: p.loc.String(), Capabilities: p.caps.clone()}
	tr, _ := p.def["tradability"].(map[string]any)
	sess, _ := tr["sessions"].(map[string]any)
	for kind, v := range sess {
		if mode, ok := v.(string); ok {
			info.Sessions = append(info.Sessions, SessionPolicy{Kind: kind, Mode: mode})
		}
	}
	sort.Slice(info.Sessions, func(i, j int) bool {
		a, b := info.Sessions[i].Kind, info.Sessions[j].Kind
		if (a == "default") != (b == "default") {
			return a == "default"
		}
		return a < b
	})
	return info, true
}

// Resolve returns the rule set of spec under a profile, compiling it on first use and
// whenever the spec differs from the one cached for the same (profile, scope, symbol).
func (r *Resolver) Resolve(profileName string, spec *Spec) (*RuleSet, error) {
	k := Key{profileName, spec.Scope, spec.Symbol}
	r.mu.RLock()
	rs, p := r.cache[k], r.profiles[profileName]
	r.mu.RUnlock()
	if rs != nil && rs.spec.equal(spec) {
		return rs, nil
	}
	if p == nil {
		return nil, fmt.Errorf("rule: unknown profile %q", profileName)
	}
	rs, err := compile(p, spec)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	if r.profiles[profileName] == p { // not replaced by a concurrent Load
		r.cache[k] = rs
	}
	r.mu.Unlock()
	return rs, nil
}

// Lookup returns the rule set cached by an earlier Resolve, nil when there is none.
func (r *Resolver) Lookup(k Key) *RuleSet {
	r.mu.RLock()
	rs := r.cache[k]
	r.mu.RUnlock()
	return rs
}
