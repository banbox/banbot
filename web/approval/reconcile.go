package approval

import (
	"errors"

	"os"
	"path/filepath"
	"time"

	acct "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/internal/goroutine"
)

type Reconciliation struct {
	Conclusion   string `json:"conclusion"`
	Source       string `json:"source"`
	CheckedAtMS  int64  `json:"checked_at_ms"`
	VerifiedBy   string `json:"verified_by,omitempty"`
	VerifiedAtMS int64  `json:"verified_at_ms,omitempty"`
}

func (a *Service) ClaimDispatchGuard(id string) (*os.File, error) {
	if !ValidID(id) {
		return nil, ErrNotFound
	}
	if err := os.Mkdir(a.dispatchDir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	info, err := os.Lstat(a.dispatchDir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("approval dispatch requires a private directory")
	}
	path := filepath.Join(a.dispatchDir, id)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := lockDispatch(file); err != nil {
		_ = file.Close()
		if dispatchLockBusy(err) {
			return nil, ErrConflict
		}
		return nil, err
	}
	return file, nil
}

func (a *Service) StartReconciliation(interval time.Duration) {
	if a == nil {
		return
	}
	a.stopReconcile = make(chan struct{})
	a.workers.Add(1)
	goroutine.Detached("approval.Service.StartReconciliation", func() {
		defer a.workers.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		cursor := a.ReconcileAll(time.Now(), 0)
		for {
			select {
			case <-a.stopReconcile:
				return
			case <-ticker.C:
				a.SyncBlockMarker()
				cursor = a.ReconcileAll(time.Now(), cursor)
			}
		}
	})
}

func (a *Service) ReconcileAll(now time.Time, cursor int64) int64 {
	if a == nil || !a.EnvOK() {
		return 0
	}
	records, next, err := a.Store.Unresolved(a.Policy.Node, a.ports.DefaultAccount(), cursor, now.Add(-Window).UnixMilli())
	if err != nil {
		LogStoreError("list unresolved approvals", "")
		return cursor
	}
	idsByAccount := make(map[string][]string)
	for _, record := range records {
		if ValidID(record.ID) {
			idsByAccount[record.Account] = append(idsByAccount[record.Account], record.ID)
		}
	}
	audits := make(map[string]map[string]control.RemoteAuditRecord, len(idsByAccount))
	for account, ids := range idsByAccount {
		records, err := a.ports.Remote().MCPApprovalAudit(account, ids)
		if err == nil {
			audits[account] = records
		}
	}
	for _, record := range records {
		if ValidID(record.ID) {
			a.reconcileApproval(record, audits[record.Account][record.ID], now)
		}
	}
	return next
}

func (a *Service) reconcileApproval(record Record, audit control.RemoteAuditRecord, now time.Time) {
	var guard *os.File
	if record.Status == "dispatching" {
		var err error
		guard, err = a.ClaimDispatchGuard(record.ID)
		if err != nil {
			if !errors.Is(err, ErrConflict) {
				LogStoreError("lock unresolved dispatch", record.ID)
			}
			return
		}
		defer guard.Close()
	}
	status, conclusion, source, result := a.approvalConclusion(record, audit)
	if record.Status == "dispatching" && conclusion == "needs_review" &&
		now.Before(time.UnixMilli(record.DispatchedAtMS).Add(DispatchTimeout)) {
		return
	}
	outcome := Reconciliation{Conclusion: conclusion, Source: source, CheckedAtMS: now.UnixMilli()}
	err := a.Store.Reconcile(record, status, outcome, result)
	if err != nil && !errors.Is(err, ErrConflict) {
		LogStoreError("reconcile approval", record.ID)
	}
	if err == nil && record.Status == "dispatching" && status == "unknown" {
		// An interrupted dispatch has no evidence: say so loudly; the principal stays paused on real accounts.
		record.Status = status
		a.Notify("unknown", record, "dispatch interrupted and no order evidence found; this principal is paused until an admin verifies the outcome")
	}
	if err == nil && status != "unknown" && record.Status == "dispatching" {
		record.Status = status
		a.Notify("reconciled", record, "reconciled from "+source+": "+conclusion)
	}
	if err == nil && guard != nil {
		_ = guard.Close()
		_ = os.Remove(guard.Name())
	}
}

func (a *Service) approvalConclusion(record Record, audit control.RemoteAuditRecord) (status, conclusion, source string, result *Result) {
	cmd := record.RemoteCommand()
	if status, result := ReconcileOrderTargets(record, a.OrderEvidence(record)); status != "" {
		conclusion := "executed"
		if status == "failed" {
			conclusion = "not_executed"
		}
		return status, conclusion, "order_manager", result
	}
	if cmd.Action != control.RemoteActionForceEnter {
		if outcome, ok := a.ports.Remote().MCPApprovalOutcome(cmd); ok &&
			(cmd.Action != control.RemoteActionCloseOrder || outcome.CloseNum > 0 && outcome.CloseNum == len(record.Preview.Targets)) {
			return "succeeded", "executed", "remote_idempotency", &Result{
				Submitted: outcome.Submitted, CloseCount: outcome.CloseNum, EntryUntilMS: outcome.UntilMS,
			}
		}
	}
	if audit.Action == cmd.Action && audit.Actor == record.Actor && audit.TimeMS >= record.DispatchedAtMS {
		switch audit.Status {
		case "ok":
			if cmd.Action != control.RemoteActionForceEnter &&
				(cmd.Action != control.RemoteActionCloseOrder || audit.CloseNum > 0 && audit.CloseNum == len(record.Preview.Targets)) {
				return "succeeded", "executed", "remote_audit", &Result{
					Submitted: audit.Submitted, CloseCount: audit.CloseNum, EntryUntilMS: audit.UntilMS,
				}
			}
		case "rejected", "rate_limited":
			return "failed", "not_executed", "remote_audit", nil
		}
	}
	return "unknown", "needs_review", "insufficient_evidence", nil
}

func ReconcileOrderTargets(record Record, evidence []acct.RemoteApprovalEvidence) (string, *Result) {
	if record.Action == "force_enter" {
		if len(evidence) == 1 {
			switch evidence[0].Status {
			case "hub_acknowledged":
				return "succeeded", &Result{Submitted: true}
			case "hub_rejected":
				return "failed", nil
			}
		}
		return "", nil
	}
	if record.RemoteCommand().Action != control.RemoteActionCloseOrder || len(record.Preview.Targets) == 0 {
		return "", nil
	}
	byOrder := make(map[int64]string, len(evidence))
	for _, item := range evidence {
		switch item.Status {
		case "hub_acknowledged":
			byOrder[item.OrderID] = "submitted"
		case "hub_rejected":
			byOrder[item.OrderID] = "not_executed"
		}
	}
	if record.Result != nil {
		for _, target := range record.Result.Targets {
			if byOrder[target.OrderID] == "" && (target.Status == "submitted" || target.Status == "skipped" || target.Status == "stale") {
				byOrder[target.OrderID] = target.Status
			}
		}
	}
	result := &Result{}
	for _, target := range record.Preview.Targets {
		state := byOrder[target.OrderID]
		if state == "" || target.OrderID <= 0 {
			return "", nil
		}
		result.Targets = append(result.Targets, control.RemoteCloseOutcome{
			OrderID: target.OrderID, Pair: target.Pair, Strategy: target.Strategy, Status: state,
		})
		if state == "submitted" {
			result.CloseCount++
		} else {
			result.FailedCount++
		}
	}
	result.Submitted = result.CloseCount > 0
	switch {
	case result.FailedCount == 0:
		return "succeeded", result
	case result.CloseCount == 0:
		return "failed", result
	default:
		return "partial", result
	}
}
