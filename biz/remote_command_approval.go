package biz

import (
	"fmt"
	"slices"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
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
	id       string
	closeIDs []int64
	check    func() *errs.Error
	admit    func() *errs.Error
	boundary func(RemoteMCPDispatchState) *errs.Error
	targets  []RemoteCloseOutcome
}

// RemoteMCPDispatchState describes the target at the approval write boundary.
type RemoteMCPDispatchState struct {
	Order        *ormo.InOutOrder
	Job          *RemoteJobControl
	EntryUntilMS int64
}

// DispatchApprovedMCP is the control-plane entry point after the approval
// service durably claims the operation. The caller retains the durable receipt.
// admit can do I/O and runs without the trading lock at each write boundary.
// boundary runs with the trading lock held and must only check in-memory state.
func (s *RemoteCommandService) DispatchApprovedMCP(cmd RemoteCommand, id string, closeIDs []int64, check, admit func() *errs.Error, boundary func(RemoteMCPDispatchState) *errs.Error) (*RemoteMCPResult, *errs.Error) {
	if s.deps == nil || s.deps.Core == nil || s.deps.Core.RunEnv != core.RunEnvDryRun || s.deps.Core.EnvReal ||
		cmd.Source != RemoteSourceMCP || cmd.Principal == "" || cmd.Idempotency == "" || id == "" || check == nil || admit == nil || boundary == nil {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "dry-run server approval required")
	}
	switch cmd.Action {
	case RemoteActionCloseOrder:
		if s.deps.Orders == nil || len(closeIDs) == 0 || !cmd.All && (len(closeIDs) != 1 || closeIDs[0] != cmd.OrderID) {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "approved close targets required")
		}
	case RemoteActionForceEnter, RemoteActionSetJobParams, RemoteActionSetJobEnabled, RemoteActionSetEntryPause:
	default:
		return nil, errs.NewMsg(errs.CodeParamInvalid, "unsupported approval action")
	}
	cmd.Confirmed = true
	cmd.approval = &remoteMCPApproval{id: id, closeIDs: closeIDs, check: check, admit: admit, boundary: boundary}
	result, err := s.run(cmd, cmd.Action == RemoteActionCloseOrder)
	if result == nil {
		return nil, err
	}
	return &RemoteMCPResult{RemoteCommandResult: *result, Targets: cmd.approval.targets}, err
}

// Wait for the trading lock before sampling the marker. If the subsequent
// lock attempt would wait, discard the sample and try again after the wait.
func (a *remoteMCPApproval) lockBoundary(lock interface {
	Lock()
	TryLock() bool
	Unlock()
}) *errs.Error {
	if a == nil {
		lock.Lock()
		return nil
	}
	for {
		lock.Lock()
		lock.Unlock()
		if err := a.admit(); err != nil {
			return err
		}
		if lock.TryLock() {
			return nil
		}
	}
}

func (s *RemoteCommandService) checkMCPBoundary(cmd RemoteCommand, state RemoteMCPDispatchState) *errs.Error {
	if s.deps.Core.RunEnv != core.RunEnvDryRun || s.deps.Core.EnvReal {
		return errs.NewMsg(errs.CodeParamInvalid, "dry-run server approval required")
	}
	if err := s.checkAccount(cmd.Account); err != nil {
		return err
	}
	return cmd.approval.boundary(state)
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
		if err := cmd.approval.lockBoundary(lock); err != nil {
			result.FailNum++
			cmd.approval.targets = append(cmd.approval.targets, target)
			continue
		}
		order := orders[id]
		req := approvedCloseRequest(cmd, id, order)
		var localExit *OrderMgr
		if req != nil {
			target.Pair, target.Strategy = order.Symbol, order.Strategy
			switch mgr := manager.(type) {
			case *LocalOrderMgr:
				localExit = &mgr.OrderMgr
			case *HubOrderMgr, *SharedOrderMgr:
				// Execution-backed managers submit against this identity.
				view, identity := *order, *order.IOrder
				view.IOrder = &identity
				order = &view
			}
		}
		boundaryState := RemoteMCPDispatchState{}
		if req != nil {
			boundaryState.Order = order
		}
		if s.checkMCPBoundary(cmd, boundaryState) != nil {
			req = nil
		}
		if req != nil && localExit != nil {
			// The local manager's ordinary full exit does not read ExitReq.Amount.
			// Freeze the approved amount before releasing the open-order lock.
			if order.ExitTag != "" || order.Exit != nil {
				target.Status, req = "skipped", nil
			} else {
				localExit.setExit(order, 0, req.Tag, localExit.orderType(), 0)
				order.Exit.Amount = req.Amount
			}
		}
		lock.Unlock()
		if req != nil {
			var closed *ormo.InOutOrder
			var exitErr *errs.Error
			if localExit != nil {
				closed, exitErr = localExit.postOrderExit(order)
			} else {
				closed, exitErr = manager.ExitOrder(order, req)
			}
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

func approvedCloseRequest(cmd RemoteCommand, id int64, order *ormo.InOutOrder) *strat.ExitReq {
	if order == nil || order.IOrder == nil || order.ID != id || order.Enter == nil || order.Status >= ormo.InOutStatusFullExit {
		return nil
	}
	quantity := order.Enter.Filled
	if order.Exit != nil {
		quantity -= order.Exit.Filled
	}
	if !remoteFinite(quantity) || quantity < 0 {
		return nil
	}
	direction := core.OdDirtLong
	if order.Short {
		direction = core.OdDirtShort
	}
	return &strat.ExitReq{Tag: core.ExitTagUserExit, Force: true, OrderID: id, StratName: order.Strategy,
		Dirt: direction, Amount: quantity, FilledOnly: quantity > 0, UnFillOnly: quantity == 0,
		CommandID: fmt.Sprintf("approval/%s/%d", cmd.approval.id, id)}
}

// MCPApprovalJobState reads the precise job referenced by a preview.
func (s *RemoteCommandService) MCPApprovalJobState(account string, id RemoteJobID) (RemoteJobControl, bool) {
	if s.deps == nil || s.deps.Strategies == nil {
		return RemoteJobControl{}, false
	}
	job := s.remoteJob(account, id)
	if job == nil {
		return RemoteJobControl{}, false
	}
	state := s.jobControlState(account, id, job)
	state.mu.Lock()
	defer state.mu.Unlock()
	return s.mcpApprovalJobStateLocked(account, id, state)
}

func (s *RemoteCommandService) mcpApprovalJobStateLocked(account string, id RemoteJobID, state *remoteJobState) (RemoteJobControl, bool) {
	job := state.job
	if job.Env == nil || job.IsWarmUpState() || job.PairRemovalPending() || s.remoteJob(account, id) != job {
		return RemoteJobControl{}, false
	}
	snap := job.ExecutionSnapshot()
	enabled := !state.paused && (snap.MaxOpenLong >= 0 || snap.MaxOpenShort >= 0)
	params := remoteJobParams(job, state.params)
	return RemoteJobControl{RemoteJobID: id, Enabled: enabled, CanToggle: enabled || state.paused,
		CanEdit: job.Strat.OnPostApi != nil && len(params) > 0, Params: params}, true
}

func (s *RemoteCommandService) checkMCPJobBoundary(cmd RemoteCommand, state *remoteJobState, until int64) *errs.Error {
	snapshot, ok := s.mcpApprovalJobStateLocked(cmd.Account, cmd.Job, state)
	var job *RemoteJobControl
	if ok {
		job = &snapshot
	}
	return s.checkMCPBoundary(cmd, RemoteMCPDispatchState{Job: job, EntryUntilMS: until})
}

func (s *RemoteCommandService) runApprovedMCPEntryPause(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	if s.deps.Clock == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime clock is required")
	}
	var until int64
	if !cmd.Enable {
		until = s.clockMS() + int64(cmd.DisableHours)*3600*1000
	}
	var err *errs.Error
	update := func(current int64) (int64, bool) {
		err = s.checkMCPBoundary(cmd, RemoteMCPDispatchState{EntryUntilMS: current})
		return until, err == nil
	}
	for {
		s.deps.Core.UpdateNoEnterUntil(cmd.Account, func(int64) (int64, bool) { return 0, false })
		if err := cmd.approval.admit(); err != nil {
			return nil, err
		}
		if s.deps.Core.TryUpdateNoEnterUntil(cmd.Account, update) {
			break
		}
	}
	if err != nil {
		return nil, err
	}
	return &RemoteCommandResult{UntilMS: until}, nil
}

// MCPApprovalOutcome returns a copy of the successful outcome for the command's
// MCP idempotency key, scoped to its principal, account and action.
func (s *RemoteCommandService) MCPApprovalOutcome(cmd RemoteCommand) (*RemoteCommandResult, bool) {
	if cmd.Source != RemoteSourceMCP || cmd.Principal == "" || cmd.Account == "" || cmd.Action == "" || cmd.Idempotency == "" {
		return nil, false
	}
	key := remoteCommandKey{cmd.Source, cmd.commandPrincipal(), cmd.Account, cmd.Action, cmd.Idempotency}
	s.mu.Lock()
	outcome, ok := s.seen[key]
	s.mu.Unlock()
	if !ok || outcome.err != nil {
		return nil, false
	}
	return &outcome.result, true
}

// MCPApprovalEvidence reads the account's Hub journal.
// A busy manager or missing command leaves it unresolved.
func (s *RemoteCommandService) MCPApprovalEvidence(account, strategy, commandID string, orderID int64) (RemoteApprovalEvidence, bool) {
	if account == "" || commandID == "" || orderID < 0 {
		return RemoteApprovalEvidence{}, false
	}
	mgr, err := s.remoteOrderManager(account)
	if err != nil {
		return RemoteApprovalEvidence{}, false
	}
	hub, ok := mgr.(*HubOrderMgr)
	if !ok {
		return RemoteApprovalEvidence{}, false
	}
	return hub.mcpApprovalEvidence(strategy, commandID, orderID)
}

func (hub *HubOrderMgr) mcpApprovalEvidence(strategy, commandID string, orderID int64) (RemoteApprovalEvidence, bool) {
	if !hub.mu.TryLock() {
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
	switch {
	case command.Imported:
		orderID = acceptedApprovalOrder(command.OrderIDs, orderID)
		if orderID == 0 {
			return RemoteApprovalEvidence{}, false
		}
	case orderID == 0:
		entry := command.Pending
		if entry == nil || entry.Action != execution.PendingCreate || entry.ID != commandID ||
			entry.Strategy != binding.ID || command.OrderID <= 0 {
			return RemoteApprovalEvidence{}, false
		}
		orderID = command.OrderID
	default:
		exit := command.Exit
		if exit == nil || exit.ID != commandID || exit.Strategy != binding.ID || exit.OrderID != orderID {
			return RemoteApprovalEvidence{}, false
		}
		if command.Done && !command.Rejected && !slices.ContainsFunc(command.Results, func(result execution.TimeSeriesExitResult) bool {
			return result.OrderID == orderID
		}) {
			return RemoteApprovalEvidence{}, false
		}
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

func acceptedApprovalOrder(orders []int64, orderID int64) int64 {
	if orderID == 0 && len(orders) == 1 && orders[0] > 0 {
		return orders[0]
	}
	if orderID > 0 && slices.Contains(orders, orderID) {
		return orderID
	}
	return 0
}
