package biz

import (
	"fmt"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

type RemoteCloseOutcome struct {
	OrderID  int64  `json:"order_id"`
	Pair     string `json:"pair"`
	Strategy string `json:"strategy"`
	Status   string `json:"status"`
}

type RemoteMCPResult struct {
	RemoteCommandResult
	Targets []RemoteCloseOutcome
}

type RemoteApprovalEvidence struct {
	CommandID string `json:"command_id"`
	OrderID   int64  `json:"order_id,omitempty"`
	Status    string `json:"status"`
}

type remoteMCPApproval struct {
	id         string
	closeIDs   []int64
	check      func() *errs.Error
	checkClose func(*ormo.InOutOrder) bool
	targets    []RemoteCloseOutcome
}

// DispatchApprovedMCP is the control-plane entry point after the approval
// service durably claims the operation. The caller retains the durable receipt.
func (s *RemoteCommandService) DispatchApprovedMCP(cmd RemoteCommand, id string, closeIDs []int64, check func() *errs.Error, checkClose func(*ormo.InOutOrder) bool) (*RemoteMCPResult, *errs.Error) {
	if s.deps == nil || s.deps.Core == nil || s.deps.Core.RunEnv != core.RunEnvDryRun || s.deps.Core.EnvReal ||
		cmd.Source != RemoteSourceMCP || cmd.Principal == "" || cmd.Idempotency == "" || id == "" || check == nil {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "dry-run server approval required")
	}
	switch cmd.Action {
	case RemoteActionCloseOrder:
		if s.deps.Orders == nil || len(closeIDs) == 0 || checkClose == nil || !cmd.All && (len(closeIDs) != 1 || closeIDs[0] != cmd.OrderID) {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "approved close targets required")
		}
	case RemoteActionForceEnter, RemoteActionSetJobParams, RemoteActionSetJobEnabled, RemoteActionSetEntryPause:
	default:
		return nil, errs.NewMsg(errs.CodeParamInvalid, "unsupported approval action")
	}
	cmd.Confirmed = true
	cmd.approval = &remoteMCPApproval{id: id, closeIDs: closeIDs, check: check, checkClose: checkClose}
	result, err := s.run(cmd, cmd.Action == RemoteActionCloseOrder)
	if result == nil {
		return nil, err
	}
	return &RemoteMCPResult{RemoteCommandResult: *result, Targets: cmd.approval.targets}, err
}

func (s *RemoteCommandService) runApprovedMCPClose(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	manager, err := s.remoteOrderManager(cmd.Account)
	if err != nil {
		return nil, err
	}
	orders, lock := s.deps.Orders.GetOpenODs(cmd.Account)
	result := &RemoteCommandResult{}
	cmd.approval.targets = make([]RemoteCloseOutcome, 0, len(cmd.approval.closeIDs))
	for _, id := range cmd.approval.closeIDs {
		target := RemoteCloseOutcome{OrderID: id, Status: "stale"}
		lock.Lock()
		order := orders[id]
		eligible := order != nil && order.IOrder != nil && cmd.approval.checkClose(order)
		if eligible {
			target.Pair, target.Strategy = order.Symbol, order.Strategy
		}
		lock.Unlock()
		if eligible {
			req := &strat.ExitReq{Tag: core.ExitTagUserExit, Force: true, OrderID: id, StratName: target.Strategy,
				CommandID: fmt.Sprintf("approval/%s/%d", cmd.approval.id, id)}
			closed, exitErr := manager.ExitOrder(order, req)
			switch {
			case exitErr != nil:
				target.Status = "unknown"
			case closed == nil:
				target.Status = "skipped"
			default:
				target.Status = "submitted"
				result.CloseNum++
			}
		}
		if target.Status != "submitted" {
			result.FailNum++
		}
		cmd.approval.targets = append(cmd.approval.targets, target)
	}
	result.Submitted = result.CloseNum > 0
	if result.FailNum > 0 {
		return result, errs.NewMsg(core.ErrRunTime, "%d approved close targets unconfirmed or skipped", result.FailNum)
	}
	return result, nil
}

// MCPApprovalJobState reads the precise job referenced by a preview.
func (s *RemoteCommandService) MCPApprovalJobState(account string, id RemoteJobID) (RemoteJobControl, bool) {
	if s.deps == nil || s.deps.Strategies == nil {
		return RemoteJobControl{}, false
	}
	job := s.remoteJob(account, id)
	if job == nil || job.Env == nil || job.IsWarmUpState() || job.PairRemovalPending() {
		return RemoteJobControl{}, false
	}
	state := s.jobControlState(account, id, job)
	state.mu.Lock()
	defer state.mu.Unlock()
	snap := job.ExecutionSnapshot()
	enabled := !state.paused && (snap.MaxOpenLong >= 0 || snap.MaxOpenShort >= 0)
	params := remoteJobParams(job, state.params)
	return RemoteJobControl{RemoteJobID: id, Enabled: enabled, CanToggle: enabled || state.paused,
		CanEdit: job.Strat.OnPostApi != nil && len(params) > 0, Params: params}, true
}

// MCPApprovalEvidence reads one command from the account's local Hub journal.
// A busy owner or missing command leaves the result unresolved.
func (s *RemoteCommandService) MCPApprovalEvidence(account, strategy, commandID string, orderID int64) (RemoteApprovalEvidence, bool) {
	mgr, err := s.remoteOrderManager(account)
	if err != nil {
		return RemoteApprovalEvidence{}, false
	}
	hub, ok := mgr.(*HubOrderMgr)
	if !ok || !hub.mu.TryLock() {
		return RemoteApprovalEvidence{}, false
	}
	defer hub.mu.Unlock()
	_, binding, bindErr := hub.strategy(strategy)
	if bindErr != nil {
		return RemoteApprovalEvidence{}, false
	}
	kind := "entry"
	if orderID > 0 {
		kind = "exit"
	}
	command := hub.journal.Commands[string(binding.ID)+"/"+kind+"/"+commandID]
	if command == nil {
		return RemoteApprovalEvidence{}, false
	}
	if orderID == 0 {
		orderID = command.OrderID
	}
	status := "hub_pending"
	if command.Done {
		status = "hub_acknowledged"
		if command.Rejected {
			status = "hub_rejected"
		}
	}
	return RemoteApprovalEvidence{CommandID: commandID, OrderID: orderID, Status: status}, true
}
