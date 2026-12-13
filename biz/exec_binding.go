package biz

import (
	exacct "github.com/banbox/banbot/execution/account"

	"github.com/banbox/banbot/execution/ledger"
)

// ExecKind is how a runtime's account orders are executed.
type ExecKind uint8

const (
	// ExecLocal: orders run against this process's own ledger and wallet (SimBroker), or the runtime holds no
	// trading account at all.
	ExecLocal ExecKind = iota
	// ExecShared: the runtime borrows a process-owned SharedAccount (a TSOrderMgr on an in-process ReplayHub when a bridge is attached).
	ExecShared
	// ExecHub: orders go through a Hub port (TSOrderMgr), remote or in-process on the borrowed account.
	ExecHub
)

// ExecBinding is the execution composition the runtime root hands to biz. It is built by one of LocalExec,
// SharedExec or HubExec, which fix the legal field combinations:
//
//	local   no field set
//	shared  SharedExecution (+ SharedOrderBridge for the replay TSOrderMgr)
//	hub     HubOrderBridge; plus SharedExecution only for an embedded Hub (HubOrderBridge.LocalAccount)
type ExecBinding struct {
	HubOrderBridge    *HubOrderBridgeConfig
	SharedExecution   *exacct.SharedAccountBorrow
	SharedOrderBridge *SharedOrderBridgeConfig
}

// LocalExec is the binding of a runtime that owns its ledger locally.
func LocalExec() ExecBinding { return ExecBinding{} }

// SharedExec binds a runtime to a borrowed shared account; bridge may be nil (market-data / owner only).
func SharedExec(account *exacct.SharedAccountBorrow, bridge *SharedOrderBridgeConfig) ExecBinding {
	return ExecBinding{SharedExecution: account, SharedOrderBridge: bridge}
}

// HubExec binds a runtime to a Hub. account is the borrowed account of an embedded Hub (nil for a remote one).
func HubExec(hub *HubOrderBridgeConfig, account *exacct.SharedAccountBorrow) ExecBinding {
	return ExecBinding{HubOrderBridge: hub, SharedExecution: account}
}

// ExecKind reports the composition.
func (b ExecBinding) ExecKind() ExecKind {
	switch {
	case b.HubOrderBridge != nil:
		return ExecHub
	case b.SharedExecution != nil:
		return ExecShared
	}
	return ExecLocal
}

// ExecBridge is the strategy/instrument bridge of the account: the replay TSOrderMgr bridge, or the one a Hub
// carries when its account is the embedded one.
func (b ExecBinding) ExecBridge() *SharedOrderBridgeConfig {
	if b.SharedOrderBridge != nil {
		return b.SharedOrderBridge
	}
	if b.HubOrderBridge != nil && b.HubOrderBridge.LocalAccount {
		return &b.HubOrderBridge.Bridge
	}
	return nil
}

// OwnerAccount is the execution account that owns the runtime's orders: the borrowed shared account or the
// account behind the Hub bridge. ok is false for a local runtime.
func (b ExecBinding) OwnerAccount() (key ledger.AccountKey, ok bool) {
	switch {
	case b.SharedExecution != nil:
		return b.SharedExecution.AccountKey(), true
	case b.HubOrderBridge != nil:
		return b.HubOrderBridge.Account, true
	}
	return ledger.AccountKey{}, false
}
