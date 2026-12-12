package biz

import (
	"slices"
	"strings"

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
	mgr      IOrderMgr
	local    *LocalOrderMgr // mgr when it is a simulated manager
	openOds  map[int64]*ormo.InOutOrder
	openLock *deadlock.Mutex
	wallet   *BanWallets // nil until the wallet exists
}

// trades reports whether the account takes part in bars. NoTrade is read live: the config pointer is shared.
func (r *accountRun) trades() bool { return r.cfg != nil && !r.cfg.NoTrade }

// managerRun is a registered order manager under the account it serves.
type managerRun struct {
	name string
	mgr  IOrderMgr
}

// accountRunSet is the immutable per-bar view of a runtime's accounts: execution accounts in name order and every
// registered order manager. Trader swaps a new set into TradingState.runs when the manager/wallet registry, the
// open-order registry, the account list or the account-name mapping changes; a bar only compares those versions.
type accountRunSet struct {
	runs     []accountRun
	managers []managerRun
	// hubBacked: the account's equity is read from a shared/Hub ledger instead of the wallet.
	hubBacked bool

	owner      *RuntimeDeps
	tradingVer uint64
	openGen    uint64
	accounts   int
	renamed    bool
	defaultAcc string
}

var emptyAccountRuns = &accountRunSet{}

func (s *accountRunSet) valid(d *RuntimeDeps, trading *TradingState) bool {
	return s.owner == d && s.tradingVer == trading.ver.Load() && s.openGen == d.Orders.OpenGeneration() &&
		s.accounts == len(d.Accounts) && s.renamed == d.accountsRenamed() && s.defaultAcc == d.DefaultAccount
}

// accountsRenamed reports that every execution account is served by the default account: a simulated runtime
// keeps its orders, manager and wallet under DefaultAccount.
func (d *RuntimeDeps) accountsRenamed() bool {
	return d.Core != nil && !d.Core.EnvReal && d.DefaultAccount != ""
}

// accountKey maps an execution account to the account owning its manager, wallet and open orders.
func (d *RuntimeDeps) accountKey(account string) string {
	if d.accountsRenamed() {
		return d.DefaultAccount
	}
	return account
}

// accountRuns returns the current account-run snapshot, rebuilding it when anything it resolved has changed.
// Concurrent callers may both rebuild; the results are identical, so the last store wins.
func (t *Trader) accountRuns() *accountRunSet {
	if t == nil || t.runtime == nil {
		return emptyAccountRuns
	}
	d := t.runtime
	trading := d.Trading
	if trading == nil {
		return buildAccountRuns(d, nil)
	}
	if cur := trading.runs.Load(); cur != nil && cur.valid(d, trading) {
		return cur
	}
	set := buildAccountRuns(d, trading)
	trading.runs.Store(set)
	return set
}

func buildAccountRuns(d *RuntimeDeps, trading *TradingState) *accountRunSet {
	set := &accountRunSet{owner: d, accounts: len(d.Accounts), renamed: d.accountsRenamed(), defaultAcc: d.DefaultAccount}
	if trading != nil {
		// read the version first: a registry change racing the build leaves the set stale, and the next bar rebuilds it
		set.tradingVer = trading.ver.Load()
		set.hubBacked = d.SharedExecution != nil || d.HubOrderBridge != nil || trading.hubReader.Load() != nil
		managers := trading.OrderManagersSnapshot()
		set.managers = make([]managerRun, 0, len(managers))
		for name, mgr := range managers {
			set.managers = append(set.managers, managerRun{name: name, mgr: mgr})
		}
		slices.SortFunc(set.managers, func(a, b managerRun) int { return strings.Compare(a.name, b.name) })
	}
	set.openGen = d.Orders.OpenGeneration()
	keys := make([]string, 0, len(d.Accounts))
	for key := range d.Accounts {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	set.runs = make([]accountRun, 0, len(keys))
	for _, key := range keys {
		name := d.accountKey(key)
		run := accountRun{key: key, name: name, cfg: d.Accounts[key]}
		if trading != nil {
			run.mgr = trading.OrderManager(name)
			run.wallet = trading.LookupWallet(name)
		}
		run.local, _ = run.mgr.(*LocalOrderMgr)
		if d.Orders != nil {
			run.openOds, run.openLock = d.Orders.GetOpenODs(name)
		} else {
			run.openLock = &deadlock.Mutex{}
		}
		set.runs = append(set.runs, run)
	}
	return set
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
