package common

import (
	"slices"
	"sort"
	"sync"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
)

// Fleet is the process-level view shared by the per-account handler sets of one API server: which account
// runtimes are attached and, when the server was given the root configuration, the accounts and users of the whole
// process. Each attached account keeps its own runtime and handler set (single writer per account); the Fleet only
// answers the questions that span accounts: who may log in, which accounts are active, which markets exist.
type Fleet struct {
	mu    sync.RWMutex
	root  *config.Config
	deps  map[string]*biz.RuntimeDeps
	order []string
	once  map[any]bool
}

// NewFleet returns an empty fleet. root is the configuration of the whole process (every account, the api_server
// users); nil means the fleet is described by its attached runtimes only.
func NewFleet(root *config.Config) *Fleet {
	return &Fleet{root: root, deps: map[string]*biz.RuntimeDeps{}}
}

// Add attaches the runtime of one account.
func (f *Fleet) Add(account string, deps *biz.RuntimeDeps) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.deps[account]; !ok {
		f.order = append(f.order, account)
	}
	f.deps[account] = deps
}

// Remove detaches an account's runtime.
func (f *Fleet) Remove(account string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.deps, account)
	f.order = slices.DeleteFunc(f.order, func(name string) bool { return name == account })
}

// Deps returns the runtime attached for the account, nil when none is.
func (f *Fleet) Deps(account string) *biz.RuntimeDeps {
	if f == nil {
		return nil
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.deps[account]
}

// Accounts lists the attached accounts, sorted.
func (f *Fleet) Accounts() []string {
	if f == nil {
		return nil
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	names := slices.Clone(f.order)
	sort.Strings(names)
	return names
}

// First reports true the first time it is called with key and false afterwards: a resource shared by the account
// runtimes of the process (the kill switch) is bound once.
func (f *Fleet) First(key any) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.once == nil {
		f.once = map[any]bool{}
	}
	if f.once[key] {
		return false
	}
	f.once[key] = true
	return true
}

// Root is the configuration of the whole process; nil when the fleet was built without one.
func (f *Fleet) Root() *config.Config {
	if f == nil {
		return nil
	}
	return f.root
}

// Active reports whether the account runs in this process: attached, or configured and tradable in the root.
func (f *Fleet) Active(account string) bool {
	if f == nil {
		return false
	}
	f.mu.RLock()
	_, attached := f.deps[account]
	f.mu.RUnlock()
	if attached {
		return true
	}
	return f.root != nil && f.root.Accounts[account] != nil
}

// Tradable lists the tradable accounts of the process, sorted: from the root configuration when there is one,
// else from the attached runtimes.
func (f *Fleet) Tradable() []string {
	if f == nil {
		return nil
	}
	var names []string
	if f.root != nil {
		for name, acc := range f.root.Accounts {
			if acc != nil && !acc.NoTrade {
				names = append(names, name)
			}
		}
		sort.Strings(names)
		return names
	}
	for _, name := range f.Accounts() {
		deps := f.Deps(name)
		if deps == nil {
			continue
		}
		if acc := deps.AccountConfigs()[name]; acc == nil || !acc.NoTrade {
			names = append(names, name)
		}
	}
	return names
}

// MarketRefs is the union of the markets of every attached runtime, by label.
func (f *Fleet) MarketRefs() []core.MarketRef {
	refs := []core.MarketRef{}
	seen := map[string]bool{}
	for _, name := range f.Accounts() {
		deps := f.Deps(name)
		if deps == nil || deps.Core == nil {
			continue
		}
		for _, ref := range deps.Core.MarketRefs() {
			if !seen[ref.Label] {
				seen[ref.Label] = true
				refs = append(refs, ref)
			}
		}
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].Label < refs[j].Label })
	return refs
}
