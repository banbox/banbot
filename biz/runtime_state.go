package biz

import (
	"sync"
	"sync/atomic"
)

// TradingState owns the account-scoped managers and wallets for one Runtime.
// The registries remain concrete maps behind the state so lookup and lazy
// writes use one per-runtime lock. There are no package-level registries.
type TradingState struct {
	orderManagers map[string]IOrderMgr
	wallets       map[string]*VenueBalances
	registryMu    sync.RWMutex
	triggerMu     sync.Mutex
	// ver advances whenever the set of account managers or wallets changes; the account-run snapshot is rebuilt
	// when it no longer matches (see accountRunSet).
	ver  atomic.Uint64
	runs atomic.Pointer[accountRunSet]

	// Runtime-scoped services. They live exactly as long as this state: Reset releases them.
	hubReader atomic.Pointer[HubAccountReader]
	hubTS     atomic.Pointer[hubTSReaderEntry]
	hubSettle atomic.Pointer[HubOrderMgr]
	dashboard dashboardHub
	scripts   scriptBinding
	preauth   atomic.Pointer[ScriptPreAuthGuard]
	audit     auditWriters
}

// ScriptPreAuth returns the script pre-authorization guard bound to this runtime (nil when none).
func (s *TradingState) ScriptPreAuth() *ScriptPreAuthGuard {
	if s == nil {
		return nil
	}
	return s.preauth.Load()
}

// SetScriptPreAuth binds (nil unbinds) the script pre-authorization guard of this runtime.
func (s *TradingState) SetScriptPreAuth(g *ScriptPreAuthGuard) {
	if s != nil {
		s.preauth.Store(g)
	}
}

func NewTradingState() *TradingState {
	return &TradingState{
		orderManagers: make(map[string]IOrderMgr),
		wallets:       make(map[string]*VenueBalances),
	}
}

func (s *TradingState) ensure() {
	if s == nil {
		return
	}
	s.registryMu.Lock()
	s.ensureLocked()
	s.registryMu.Unlock()
}

func (s *TradingState) ensureLocked() {
	if s.orderManagers == nil {
		s.orderManagers = make(map[string]IOrderMgr)
	}
	if s.wallets == nil {
		s.wallets = make(map[string]*VenueBalances)
	}
}

func (s *TradingState) OrderManager(account string) IOrderMgr {
	if s == nil {
		return nil
	}
	s.registryMu.RLock()
	manager := s.orderManagers[account]
	s.registryMu.RUnlock()
	return manager
}

func (s *TradingState) Wallet(account string) *VenueBalances {
	if s == nil {
		return nil
	}
	s.registryMu.Lock()
	s.ensureLocked()
	wallet := s.wallets[account]
	if wallet == nil {
		wallet = &VenueBalances{Items: make(map[string]*ItemWallet), Account: account}
		s.wallets[account] = wallet
		s.ver.Add(1)
	}
	s.registryMu.Unlock()
	return wallet
}

// LookupWallet returns the registered wallet for account without lazily
// allocating an unbound empty wallet when none exists.
func (s *TradingState) LookupWallet(account string) *VenueBalances {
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
func (s *TradingState) SetOrderManager(account string, manager IOrderMgr) {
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
func (s *TradingState) OrderManagersSnapshot() map[string]IOrderMgr {
	if s == nil {
		return nil
	}
	s.registryMu.RLock()
	result := make(map[string]IOrderMgr, len(s.orderManagers))
	for account, manager := range s.orderManagers {
		result[account] = manager
	}
	s.registryMu.RUnlock()
	return result
}

// WalletsSnapshot returns a typed copy of the wallet registry.
func (s *TradingState) WalletsSnapshot() map[string]*VenueBalances {
	if s == nil {
		return nil
	}
	s.registryMu.RLock()
	result := make(map[string]*VenueBalances, len(s.wallets))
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
	s.orderManagers = make(map[string]IOrderMgr)
	s.wallets = make(map[string]*VenueBalances)
	s.ver.Add(1)
	s.runs.Store(nil)
	s.registryMu.Unlock()
	s.hubReader.Store(nil)
	s.hubTS.Store(nil)
	s.hubSettle.Store(nil)
	s.scripts.set(nil)
	s.preauth.Store(nil)
	s.ver.Add(1)
}
