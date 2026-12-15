package orders

import (
	"slices"

	exacct "github.com/banbox/banbot/execution/account"

	"github.com/banbox/banbot/biz/account"
)

// ApprovalEvidenceExpired is the evidence status of a command that was executed but whose record left the journal
// (ts_command_retention.go). It carries no verdict: the approval keeps its recorded state.
const ApprovalEvidenceExpired = "hub_expired"

func (hub *TSOrderMgr) McpApprovalEvidence(strategy, commandID string, orderID int64) (account.RemoteApprovalEvidence, bool) {
	if !hub.Mu.TryLockClean() { // reads the command table only
		return account.RemoteApprovalEvidence{}, false
	}
	defer hub.Mu.Unlock()
	_, binding, bindErr := hub.strategy(strategy)
	if bindErr != nil {
		return account.RemoteApprovalEvidence{}, false
	}
	kind := "entry"
	if orderID > 0 {
		kind = "exit"
	}
	key := string(binding.ID) + "/" + kind + "/" + commandID
	command := hub.Journal.Commands[key]
	if command == nil {
		if hub.commandRetiredLocked(key) {
			// executed, and its record was dropped after the retention: the outcome can no longer be told
			return account.RemoteApprovalEvidence{CommandID: commandID, OrderID: orderID, Status: ApprovalEvidenceExpired}, true
		}
		return account.RemoteApprovalEvidence{}, false
	}
	switch {
	case orderID == 0:
		entry := command.Pending
		if entry == nil || entry.Action != exacct.PendingCreate || entry.ID != commandID ||
			entry.Strategy != binding.ID || command.OrderID <= 0 {
			return account.RemoteApprovalEvidence{}, false
		}
		orderID = command.OrderID
	default:
		exit := command.Exit
		if exit == nil || exit.ID != commandID || exit.Strategy != binding.ID || exit.OrderID != orderID {
			return account.RemoteApprovalEvidence{}, false
		}
		if command.Done && !command.Rejected && !slices.ContainsFunc(command.Results, func(result exacct.TimeSeriesExitResult) bool {
			return result.OrderID == orderID
		}) {
			return account.RemoteApprovalEvidence{}, false
		}
	}
	status := "hub_pending"
	if command.Done {
		status = "hub_acknowledged"
		if command.Rejected {
			status = "hub_rejected"
		}
	}
	return account.RemoteApprovalEvidence{CommandID: commandID, OrderID: orderID, Status: status}, true
}
