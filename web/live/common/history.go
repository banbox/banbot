package common

import "github.com/banbox/banbot/orm/ormo"

// The accounts of one dry-run bot share one task of the order database (real accounts have their own), so a
// history read of one account can reach the rows of another. A row written by an execution-backed runtime names
// its account in the archive key and is filtered exactly; what names no account is reported as shared.

// HistoryShared reports a bot that is not real and runs more than one account.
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
	return len(names) > 1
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
