package rtenv

import (
	"slices"
	"sync"

	"github.com/banbox/banbot/config"
)

// AccountBook is the execution-account state of one Runtime: the immutable account configurations the runtime
// trades with and the one value that changes while a run is live, the stake amount of an account sized by
// percentage (stake_pct). The set of account names is fixed at construction. Trader, Wallet and Strategy share
// one book by pointer; the stake amounts are guarded by the book's own lock, the configurations need none.
//
// All methods are safe on a nil book, which behaves as an empty book.
type AccountBook struct {
	mu       sync.RWMutex
	accounts map[string]*config.AccountConfig
	stakePct map[string]float64
}

// NewAccountBook shares accounts read-only: the configurations are never modified through the book.
func NewAccountBook(accounts map[string]*config.AccountConfig) *AccountBook {
	return &AccountBook{accounts: accounts, stakePct: make(map[string]float64, len(accounts))}
}

// StakePctAmt is the amount currently allowed per order of an account sized by percentage; 0 = not computed.
func (b *AccountBook) StakePctAmt(name string) float64 {
	if b == nil {
		return 0
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.stakePct[name]
}

// SetStakePctAmt stores the amount of a known account.
func (b *AccountBook) SetStakePctAmt(name string, amount float64) {
	b.UpdateStakePctAmt(name, func(float64) float64 { return amount })
}

// UpdateStakePctAmt replaces the amount of a known account with next(current), atomically. Unknown accounts
// are ignored.
func (b *AccountBook) UpdateStakePctAmt(name string, next func(current float64) float64) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.accounts[name]; ok {
		b.stakePct[name] = next(b.stakePct[name])
	}
}

// Map returns the account map for iteration and lookup. Names are never added or removed after construction
// and the entries are read-only.
func (b *AccountBook) Map() map[string]*config.AccountConfig {
	if b == nil {
		return nil
	}
	return b.accounts
}

// Get returns the account's configuration (nil when unknown).
func (b *AccountBook) Get(name string) *config.AccountConfig {
	if b == nil {
		return nil
	}
	return b.accounts[name]
}

// Len is the number of accounts.
func (b *AccountBook) Len() int {
	if b == nil {
		return 0
	}
	return len(b.accounts)
}

// Names returns the account names in ascending order.
func (b *AccountBook) Names() []string {
	if b == nil {
		return nil
	}
	names := make([]string, 0, len(b.accounts))
	for name := range b.accounts {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}
