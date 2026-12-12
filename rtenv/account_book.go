package rtenv

import (
	"slices"
	"sync"

	"github.com/banbox/banbot/config"
)

// AccountBook is the mutable execution-account state of one Runtime: the account configurations the runtime
// trades with (cloned from the immutable Config snapshot at construction) and the lock that guards their runtime
// fields (StakePctAmt). The set of account names is fixed at construction; only field values change. Trader,
// Wallet and Strategy share one book by pointer.
//
// All methods are safe on a nil book, which behaves as an empty book without a lock.
type AccountBook struct {
	mu       sync.RWMutex
	accounts map[string]*config.AccountConfig
}

// NewAccountBook owns accounts: the caller hands the map over and must not use it afterwards.
func NewAccountBook(accounts map[string]*config.AccountConfig) *AccountBook {
	return &AccountBook{accounts: accounts}
}

// Map returns the owned account map for iteration and lookup. Names are never added or removed after
// construction; hold RLock (or Lock to write) while reading or writing the mutable fields of an entry.
func (b *AccountBook) Map() map[string]*config.AccountConfig {
	if b == nil {
		return nil
	}
	return b.accounts
}

// Get returns the account's configuration (nil when unknown). See Map for the locking rule.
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

func (b *AccountBook) RLock() {
	if b != nil {
		b.mu.RLock()
	}
}

func (b *AccountBook) RUnlock() {
	if b != nil {
		b.mu.RUnlock()
	}
}

func (b *AccountBook) Lock() {
	if b != nil {
		b.mu.Lock()
	}
}

func (b *AccountBook) Unlock() {
	if b != nil {
		b.mu.Unlock()
	}
}
