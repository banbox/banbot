package biz

import (
	"sync"
	"sync/atomic"

	accountpkg "github.com/banbox/banbot/biz/account"
	dashboardpkg "github.com/banbox/banbot/biz/dashboard"
)

// TradingState owns the account-scoped managers and wallets for one Runtime.
// The registries remain concrete maps behind the state so lookup and lazy
// writes use one per-runtime lock. There are no package-level registries.
type TradingState struct {
	orderManagers map[string]accountpkg.IOrderMgr
	wallets       map[string]*accountpkg.VenueBalances
	registryMu    sync.RWMutex
	triggerMu     sync.Mutex
	// ver advances whenever the set of account managers or wallets changes; the account-run snapshot is rebuilt
	// when it no longer matches (see accountRunSet).
	ver  atomic.Uint64
	runs atomic.Pointer[runsCell]

	// Runtime-scoped services of the packages above (see SlotOf). They live exactly as long as this state:
	// Reset releases them.
	slots     sync.Map
	dashboard dashboardpkg.Hub
}

// SubscribeDashboardChanges scopes live invalidations to one account of this runtime. A closed channel signals
// that the consumer must refresh a snapshot.
func (s *TradingState) SubscribeDashboardChanges(account string, orders, balance bool) (<-chan dashboardpkg.Change, func()) {
	return s.dashboard.Subscribe(account, orders, balance)
}

// dashboardStreamFor returns the stream of an account, or nil when nobody subscribed (a nil stream ignores events).
func (s *TradingState) DashboardStreamFor(account string) *dashboardpkg.Stream {
	if s == nil {
		return nil
	}
	return s.dashboard.StreamFor(account)
}

func NewTradingState() *TradingState {
	return &TradingState{
		orderManagers: make(map[string]accountpkg.IOrderMgr),
		wallets:       make(map[string]*accountpkg.VenueBalances),
	}
}

func (s *TradingState) ensureLocked() {
	if s.orderManagers == nil {
		s.orderManagers = make(map[string]accountpkg.IOrderMgr)
	}
	if s.wallets == nil {
		s.wallets = make(map[string]*accountpkg.VenueBalances)
	}
}

func (s *TradingState) OrderManager(account string) accountpkg.IOrderMgr {
	if s == nil {
		return nil
	}
	s.registryMu.RLock()
	manager := s.orderManagers[account]
	s.registryMu.RUnlock()
	return manager
}

func (s *TradingState) Wallet(account string) *accountpkg.VenueBalances {
	if s == nil {
		return nil
	}
	s.registryMu.Lock()
	s.ensureLocked()
	wallet := s.wallets[account]
	if wallet == nil {
		wallet = &accountpkg.VenueBalances{Items: make(map[string]*accountpkg.ItemWallet), Account: account}
		s.wallets[account] = wallet
		s.ver.Add(1)
	}
	s.registryMu.Unlock()
	return wallet
}

// LookupWallet returns the registered wallet for account without lazily
// allocating an unbound empty wallet when none exists.
func (s *TradingState) LookupWallet(account string) *accountpkg.VenueBalances {
	if s == nil {
		return nil
	}
	s.registryMu.RLock()
	wallet := s.wallets[account]
	s.registryMu.RUnlock()
	return wallet
}

// SetOrderManager binds one account manager while preserving the concrete
// registry used by the hot path. A nil manager removes the account entry.
func (s *TradingState) SetOrderManager(account string, manager accountpkg.IOrderMgr) {
	if s == nil {
		return
	}
	s.registryMu.Lock()
	s.ensureLocked()
	if manager == nil {
		delete(s.orderManagers, account)
	} else {
		s.orderManagers[account] = manager
	}
	s.ver.Add(1)
	s.registryMu.Unlock()
}

// OrderManagersSnapshot returns a typed copy for lifecycle operations that
// need to iterate the registry without holding the state lock while running a
// manager callback.
func (s *TradingState) OrderManagersSnapshot() map[string]accountpkg.IOrderMgr {
	if s == nil {
		return nil
	}
	s.registryMu.RLock()
	result := make(map[string]accountpkg.IOrderMgr, len(s.orderManagers))
	for account, manager := range s.orderManagers {
		result[account] = manager
	}
	s.registryMu.RUnlock()
	return result
}

// RangeOrderManagers calls fn for every registered manager under the registry's read lock and allocates nothing.
// fn must not call back into the registry or block (use OrderManagersSnapshot for that).
func (s *TradingState) RangeOrderManagers(fn func(accountpkg.IOrderMgr)) {
	if s == nil {
		return
	}
	s.registryMu.RLock()
	for _, manager := range s.orderManagers {
		fn(manager)
	}
	s.registryMu.RUnlock()
}

// WalletsSnapshot returns a typed copy of the wallet registry.
func (s *TradingState) WalletsSnapshot() map[string]*accountpkg.VenueBalances {
	if s == nil {
		return nil
	}
	s.registryMu.RLock()
	result := make(map[string]*accountpkg.VenueBalances, len(s.wallets))
	for account, wallet := range s.wallets {
		result[account] = wallet
	}
	s.registryMu.RUnlock()
	return result
}

// Reset releases all account-scoped managers and wallets owned by this
// runtime. Callers must have joined their lifecycle callbacks first.
func (s *TradingState) Reset() {
	if s == nil {
		return
	}
	s.registryMu.Lock()
	s.orderManagers = make(map[string]accountpkg.IOrderMgr)
	s.wallets = make(map[string]*accountpkg.VenueBalances)
	s.ver.Add(1)
	s.runs.Store(nil)
	s.registryMu.Unlock()
	s.slots.Range(func(_, v any) bool {
		v.(clearable).clear()
		return true
	})
	s.ver.Add(1)
}
