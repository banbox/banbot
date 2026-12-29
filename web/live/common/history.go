package common

import "github.com/banbox/banbot/orm/ormo"

// Every dry-run account has its own task in the order database (ormo.InitLiveTasksWithState), except that the task
// named after the bot may hold rows of several accounts from before they had their own. A row written by an
// execution-backed runtime names its account in the archive key and is filtered exactly; what names no account is
// reported as shared.

// HistoryShared reports a bot that is not real and runs more than one account, or whose history task was once
// shared: history reads of such a bot filter by account.
func (h *Core) HistoryShared() bool {
	if h.Deps.Core != nil && h.Deps.Core.IsReal() {
		return false
	}
	names := map[string]bool{}
	for name := range h.Deps.AccountConfigs() {
		names[name] = true
	}
	for _, name := range append(h.Fleet.Tradable(), h.Fleet.Accounts()...) {
		names[name] = true
	}
	if len(names) > 1 {
		return true
	}
	for name := range names {
		if h.TaskShared(name) {
			return true
		}
	}
	return false
}

// TaskShared reports an account whose history task holds rows of other accounts too.
func (h *Core) TaskShared(account string) bool {
	return h.Deps.Orders != nil && h.Deps.Orders.GetTask(account).Owner().SharedSince > 0
}

// HistoryAccount is the GetOrdersArgs.Account of a history read for account: empty while nothing is shared.
func (h *Core) HistoryAccount(account string) string {
	if h.HistoryShared() {
		return account
	}
	return ""
}

// Unattributed reports whether a shared history read holds a row that names no account.
func (h *Core) Unattributed(orders ...*ormo.InOutOrder) bool {
	if !h.HistoryShared() {
		return false
	}
	for _, od := range orders {
		if od != nil && od.Status >= ormo.InOutStatusFullExit && ormo.ArchiveKeyAccount(od.GetInfoString(ormo.OdInfoArchiveKey)) == "" {
			return true
		}
	}
	return false
}
