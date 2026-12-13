package trader

import (
	"slices"
	"strings"
	"sync/atomic"

	"github.com/banbox/banbot/biz"
	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/sasha-s/go-deadlock"
)

// accountRun is one execution account of a runtime with everything the per-bar loops need already resolved, so a
// bar visits it without a map lookup or registry lock.
type accountRun struct {
	key      string // key of RuntimeDeps.Accounts
	name     string // account that owns the manager, wallet and open orders serving key (see Trader.accountName)
	cfg      *config.AccountConfig
	acct     *accountpkg.Account
	mgr      accountpkg.IOrderMgr   // acct.Orders
	bars     accountpkg.BarObserver // acct's bar hooks: nil unless the manager follows the series clock itself
	openOds  map[int64]*ormo.InOutOrder
	openLock *deadlock.Mutex
	// snap recycles the per-bar open-order snapshot buffer of observeAccountsEquity; nil in hand-built runs.
	snap *openSnapshot
}

// openSnapshot is a one-slot buffer pool owned by one accountRun: Swap(nil) takes the buffer, Store gives it back,
// so concurrent observers never share a buffer.
type openSnapshot struct {
	buf atomic.Pointer[[]*ormo.InOutOrder]
}

// trades reports whether the account takes part in bars. NoTrade is read live: the config pointer is shared.
func (r *accountRun) trades() bool { return r.cfg != nil && !r.cfg.NoTrade }

// managerRun is a registered order manager under the account it serves.
type managerRun struct {
	name string
	mgr  accountpkg.IOrderMgr
}

// accountRunSet is the immutable per-bar view of a runtime's accounts: execution accounts in name order and every
// registered order manager. Trader swaps a new set into TradingState.runs when the manager/wallet registry, the
// open-order registry, the account list or the account-name mapping changes; a bar only compares those versions.
type accountRunSet struct {
	runs     []accountRun
	managers []managerRun

	owner      *biz.RuntimeDeps
	tradingVer uint64
	openGen    uint64
	accounts   int
	renamed    bool
	defaultAcc string
}

var emptyAccountRuns = &accountRunSet{}

func (s *accountRunSet) valid(d *biz.RuntimeDeps, trading *biz.TradingState) bool {
	return s.ownedBy(d) && s.tradingVer == trading.Version() && s.openGen == d.Orders.OpenGeneration() &&
		s.accounts == d.Accounts.Len() && s.renamed == d.AccountsRenamed() && s.defaultAcc == d.DefaultAccount
}

// ownedBy reports that d is the deps the set was built for, or another view of the same runtime (the runtime root
// hands out a new RuntimeDeps per BizDeps call over the same state).
func (s *accountRunSet) ownedBy(d *biz.RuntimeDeps) bool {
	o := s.owner
	return o == d || o != nil && o.Trading == d.Trading && o.Orders == d.Orders && o.Accounts == d.Accounts &&
		o.Core == d.Core && o.ExecBinding == d.ExecBinding
}

// accountRuns returns the current account-run snapshot, rebuilding it when anything it resolved has changed.
// Concurrent callers may both rebuild; the results are identical, so the last store wins.
func (t *Trader) accountRuns() *accountRunSet {
	if t == nil || t.runtime == nil {
		return emptyAccountRuns
	}
	return runtimeAccountRuns(t.runtime)
}

// accountRuns is Trader.accountRuns for any deps of the runtime (strategy equity reads and the trader share it).
func runtimeAccountRuns(d *biz.RuntimeDeps) *accountRunSet {
	trading := d.Trading
	if trading == nil {
		return buildAccountRuns(d, nil)
	}
	if cur, _ := trading.Snapshot().(*accountRunSet); cur != nil && cur.valid(d, trading) {
		return cur
	}
	set := buildAccountRuns(d, trading)
	trading.SetSnapshot(set)
	return set
}

func buildAccountRuns(d *biz.RuntimeDeps, trading *biz.TradingState) *accountRunSet {
	set := &accountRunSet{owner: d, accounts: d.Accounts.Len(), renamed: d.AccountsRenamed(), defaultAcc: d.DefaultAccount}
	if trading != nil {
		// read the version first: a registry change racing the build leaves the set stale, and the next bar rebuilds it
		set.tradingVer = trading.Version()
		managers := trading.OrderManagersSnapshot()
		set.managers = make([]managerRun, 0, len(managers))
		for name, mgr := range managers {
			set.managers = append(set.managers, managerRun{name: name, mgr: mgr})
		}
		slices.SortFunc(set.managers, func(a, b managerRun) int { return strings.Compare(a.name, b.name) })
	}
	set.openGen = d.Orders.OpenGeneration()
	keys := d.Accounts.Names()
	set.runs = make([]accountRun, 0, len(keys))
	accounts := make(map[string]*accountpkg.Account, len(keys))
	for _, key := range keys {
		name := d.AccountKey(key)
		run := accountRun{key: key, name: name, cfg: d.Accounts.Get(key), snap: new(openSnapshot)}
		acct := accounts[name]
		if acct == nil {
			var mgr accountpkg.IOrderMgr
			var wallet *accountpkg.VenueBalances
			if trading != nil {
				mgr, wallet = trading.OrderManager(name), trading.LookupWallet(name)
			}
			acct = newAccount(d, name, mgr, wallet)
			accounts[name] = acct
		}
		run.acct, run.mgr, run.bars = acct, acct.Orders, acct.Bars
		if d.Orders != nil {
			run.openOds, run.openLock = d.Orders.GetOpenODs(name)
		} else {
			run.openLock = &deadlock.Mutex{}
		}
		set.runs = append(set.runs, run)
	}
	return set
}

// account returns the Account serving name (see accountRun.name), or nil when no execution account maps to it.
func (s *accountRunSet) account(name string) *accountpkg.Account {
	for i := range s.runs {
		if s.runs[i].name == name {
			return s.runs[i].acct
		}
	}
	return nil
}

// find returns the run of an execution account, or nil.
func (s *accountRunSet) find(key string) *accountRun {
	for i := range s.runs {
		if s.runs[i].key == key {
			return &s.runs[i]
		}
	}
	return nil
}
