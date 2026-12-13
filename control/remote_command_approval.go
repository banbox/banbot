package control

import (
	"fmt"

	"github.com/banbox/banbot/strat/engine"

	accountpkg "github.com/banbox/banbot/biz/account"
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

type RemoteMCPApproval struct {
	Id       string
	closeIDs []int64
	check    func() *errs.Error
	Admit    func() *errs.Error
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
	if !s.approvalEnvOK() ||
		cmd.Source != RemoteSourceMCP || cmd.Principal == "" || cmd.Idempotency == "" || id == "" || check == nil || admit == nil || boundary == nil {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "dry-run server approval required")
	}
	switch cmd.Action {
	case RemoteActionCloseOrder:
		if s.Deps.Orders == nil || len(closeIDs) == 0 || !cmd.All && (len(closeIDs) != 1 || closeIDs[0] != cmd.OrderID) {
			return nil, errs.NewMsg(errs.CodeParamInvalid, "approved close targets required")
		}
	case RemoteActionForceEnter, RemoteActionSetJobParams, RemoteActionSetJobEnabled, RemoteActionSetEntryPause:
	default:
		return nil, errs.NewMsg(errs.CodeParamInvalid, "unsupported approval action")
	}
	cmd.Confirmed = true
	cmd.Approval = &RemoteMCPApproval{Id: id, closeIDs: closeIDs, check: check, Admit: admit, boundary: boundary}
	result, err := s.RunWithBotClose(cmd, cmd.Action == RemoteActionCloseOrder)
	if result == nil {
		return nil, err
	}
	return &RemoteMCPResult{RemoteCommandResult: *result, Targets: cmd.Approval.targets}, err
}

// Wait for the trading lock before sampling the marker. If the subsequent
// lock attempt would wait, discard the sample and try again after the wait.
func (a *RemoteMCPApproval) LockBoundary(lock interface {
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
		if err := a.Admit(); err != nil {
			return err
		}
		if lock.TryLock() {
			return nil
		}
	}
}

func (s *RemoteCommandService) checkMCPBoundary(cmd RemoteCommand, state RemoteMCPDispatchState) *errs.Error {
	if !s.approvalEnvOK() {
		return errs.NewMsg(errs.CodeParamInvalid, "dry-run server approval required")
	}
	if err := CheckKillSwitch(s.Deps.Kill, cmd.Source); err != nil {
		return err
	}
	if err := s.checkAccount(cmd.Account); err != nil {
		return err
	}
	return cmd.Approval.boundary(state)
}

func (s *RemoteCommandService) runApprovedMCPClose(cmd RemoteCommand) (*RemoteCommandResult, *errs.Error) {
	manager, err := s.remoteOrderManager(cmd.Account)
	if err != nil {
		return nil, err
	}
	orders, lock := s.Deps.Orders.GetOpenODs(cmd.Account)
	result := &RemoteCommandResult{}
	cmd.Approval.targets = make([]RemoteCloseOutcome, 0, len(cmd.Approval.closeIDs))
	for _, id := range cmd.Approval.closeIDs {
		target := RemoteCloseOutcome{OrderID: id, Status: "stale"}
		if err := cmd.Approval.LockBoundary(lock); err != nil {
			result.FailNum++
			cmd.Approval.targets = append(cmd.Approval.targets, target)
			continue
		}
		order := orders[id]
		req := ApprovedCloseRequest(cmd, id, order)
		var localExit accountpkg.ApprovedCloser
		if req != nil {
			target.Pair, target.Strategy = order.Symbol, order.Strategy
			switch mgr := manager.(type) {
			case accountpkg.ApprovedCloser:
				localExit = mgr
			case accountpkg.IdentityExiter:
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
				localExit.FreezeApprovedExit(order, req.Tag, req.Amount)
			}
		}
		lock.Unlock()
		if req != nil {
			var closed *ormo.InOutOrder
			var exitErr *errs.Error
			if localExit != nil {
				closed, exitErr = localExit.PostApprovedExit(order)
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
		cmd.Approval.targets = append(cmd.Approval.targets, target)
	}
	result.Submitted = result.CloseNum > 0
	if result.FailNum > 0 {
		return result, errs.NewMsg(core.ErrRunTime, "%d approved close targets unconfirmed or skipped", result.FailNum)
	}
	return result, nil
}

func ApprovedCloseRequest(cmd RemoteCommand, id int64, order *ormo.InOutOrder) *strat.ExitReq {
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
		CommandID: fmt.Sprintf("approval/%s/%d", cmd.Approval.Id, id)}
}

// MCPApprovalJobState reads the precise job referenced by a preview.
func (s *RemoteCommandService) MCPApprovalJobState(account string, id RemoteJobID) (RemoteJobControl, bool) {
	if s.Deps.Strategies == nil {
		return RemoteJobControl{}, false
	}
	job := s.remoteJob(account, id)
	if job == nil {
		return RemoteJobControl{}, false
	}
	state := s.JobControlState(account, id, job)
	state.Mu.Lock()
	defer state.Mu.Unlock()
	return s.mcpApprovalJobStateLocked(account, id, state)
}

func (s *RemoteCommandService) mcpApprovalJobStateLocked(account string, id RemoteJobID, state *remoteJobState) (RemoteJobControl, bool) {
	job := state.job
	if job.Env == nil || engine.Of(job).IsWarmUpState() || engine.Of(job).PairRemovalPending() || s.remoteJob(account, id) != job {
		return RemoteJobControl{}, false
	}
	snap := engine.Of(job).ExecutionSnapshot()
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
	if s.Deps.Clock == nil {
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
		s.Deps.Core.UpdateNoEnterUntil(cmd.Account, func(int64) (int64, bool) { return 0, false })
		if err := cmd.Approval.Admit(); err != nil {
			return nil, err
		}
		if s.Deps.Core.TryUpdateNoEnterUntil(cmd.Account, update) {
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
	key := RemoteCommandKey{cmd.Source, cmd.commandPrincipal(), cmd.Account, cmd.Action, cmd.Idempotency}
	s.Mu.Lock()
	outcome, ok := s.Seen[key]
	s.Mu.Unlock()
	if !ok || outcome.Err != nil {
		return nil, false
	}
	return &outcome.Result, true
}

// MCPApprovalEvidence reads the account's Hub journal.
// A busy manager or missing command leaves it unresolved.
func (s *RemoteCommandService) MCPApprovalEvidence(account, strategy, commandID string, orderID int64) (accountpkg.RemoteApprovalEvidence, bool) {
	if account == "" || commandID == "" || orderID < 0 {
		return accountpkg.RemoteApprovalEvidence{}, false
	}
	mgr, err := s.remoteOrderManager(account)
	if err != nil {
		return accountpkg.RemoteApprovalEvidence{}, false
	}
	hub, ok := mgr.(accountpkg.ApprovalEvidencer)
	if !ok {
		return accountpkg.RemoteApprovalEvidence{}, false
	}
	return hub.McpApprovalEvidence(strategy, commandID, orderID)
}
