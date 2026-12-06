package live

import (
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/banbox/banbot/biz"
)

const (
	approvalReconcileInterval = 10 * time.Second
	approvalDispatchTimeout   = 2 * time.Minute
	approvalReconcileBatch    = 64
)

type approvalReconciliation struct {
	Conclusion   string `json:"conclusion"`
	Source       string `json:"source"`
	CheckedAtMS  int64  `json:"checked_at_ms"`
	VerifiedBy   string `json:"verified_by,omitempty"`
	VerifiedAtMS int64  `json:"verified_at_ms,omitempty"`
}

// The guard spans the claim, the dispatch, and the receipt, including when
// multiple processes open the journal. The OS releases it on process exit.
func (a *liveApprovals) claimDispatchGuard(id string) (*os.File, error) {
	if !validApprovalID(id) {
		return nil, errApprovalNotFound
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
	if err := lockApprovalDispatch(file); err != nil {
		_ = file.Close()
		if dispatchLockBusy(err) {
			return nil, errApprovalConflict
		}
		return nil, err
	}
	return file, nil
}

func (h *apiHandlers) startApprovalReconciliation(interval time.Duration) {
	a := h.approvals
	if a == nil {
		return
	}
	a.stopReconcile = make(chan struct{})
	a.workers.Add(1)
	go func() {
		defer a.workers.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		cursor := h.reconcileApprovals(time.Now(), 0)
		for {
			select {
			case <-a.stopReconcile:
				return
			case <-ticker.C:
				h.syncBlockMarker()
				cursor = h.reconcileApprovals(time.Now(), cursor)
			}
		}
	}()
}

func (h *apiHandlers) reconcileApprovals(now time.Time, cursor int64) int64 {
	a := h.approvals
	if a == nil || !h.approvalEnvOK() {
		return 0
	}
	records, next, err := a.store.unresolved(a.policy.Node, h.deps.DefaultAccount, cursor, now.Add(-approvalWindow).UnixMilli())
	if err != nil {
		logApprovalStoreError("list unresolved approvals", "")
		return cursor
	}
	idsByAccount := make(map[string][]string)
	for _, record := range records {
		if validApprovalID(record.ID) {
			idsByAccount[record.Account] = append(idsByAccount[record.Account], record.ID)
		}
	}
	audits := make(map[string]map[string]biz.RemoteAuditRecord, len(idsByAccount))
	for account, ids := range idsByAccount {
		records, err := h.remote.MCPApprovalAudit(account, ids)
		if err == nil {
			audits[account] = records
		}
	}
	for _, record := range records {
		if validApprovalID(record.ID) {
			h.reconcileApproval(record, audits[record.Account][record.ID], now)
		}
	}
	return next
}

func (h *apiHandlers) reconcileApproval(record approvalRecord, audit biz.RemoteAuditRecord, now time.Time) {
	a := h.approvals
	var guard *os.File
	if record.Status == "dispatching" {
		var err error
		guard, err = a.claimDispatchGuard(record.ID)
		if err != nil {
			if !errors.Is(err, errApprovalConflict) {
				logApprovalStoreError("lock unresolved dispatch", record.ID)
			}
			return
		}
		defer guard.Close()
	}
	status, conclusion, source, result := h.approvalConclusion(record, audit)
	if record.Status == "dispatching" && conclusion == "needs_review" &&
		now.Before(time.UnixMilli(record.DispatchedAtMS).Add(approvalDispatchTimeout)) {
		return
	}
	outcome := approvalReconciliation{Conclusion: conclusion, Source: source, CheckedAtMS: now.UnixMilli()}
	err := a.store.reconcile(record, status, outcome, result)
	if err != nil && !errors.Is(err, errApprovalConflict) {
		logApprovalStoreError("reconcile approval", record.ID)
	}
	if err == nil && record.Status == "dispatching" && status == "unknown" {
		// An interrupted dispatch has no evidence: say so loudly; the principal stays paused on real accounts.
		record.Status = status
		h.notifyApproval("unknown", record, "dispatch interrupted and no order evidence found; this principal is paused until an admin verifies the outcome")
	}
	if err == nil && status != "unknown" && record.Status == "dispatching" {
		record.Status = status
		h.notifyApproval("reconciled", record, "reconciled from "+source+": "+conclusion)
	}
	if err == nil && guard != nil {
		_ = guard.Close()
		_ = os.Remove(guard.Name())
	}
}

func (h *apiHandlers) approvalConclusion(record approvalRecord, audit biz.RemoteAuditRecord) (status, conclusion, source string, result *approvalResult) {
	cmd := record.command()
	if status, result := reconcileOrderTargets(record, h.approvalOrderEvidence(record)); status != "" {
		conclusion := "executed"
		if status == "failed" {
			conclusion = "not_executed"
		}
		return status, conclusion, "order_manager", result
	}
	if cmd.Action != biz.RemoteActionForceEnter {
		if outcome, ok := h.remote.MCPApprovalOutcome(cmd); ok &&
			(cmd.Action != biz.RemoteActionCloseOrder || outcome.CloseNum > 0 && outcome.CloseNum == len(record.Preview.Targets)) {
			return "succeeded", "executed", "remote_idempotency", &approvalResult{
				Submitted: outcome.Submitted, CloseCount: outcome.CloseNum, EntryUntilMS: outcome.UntilMS,
			}
		}
	}
	if audit.Action == cmd.Action && audit.Actor == record.Actor && audit.TimeMS >= record.DispatchedAtMS {
		switch audit.Status {
		case "ok":
			if cmd.Action != biz.RemoteActionForceEnter &&
				(cmd.Action != biz.RemoteActionCloseOrder || audit.CloseNum > 0 && audit.CloseNum == len(record.Preview.Targets)) {
				return "succeeded", "executed", "remote_audit", &approvalResult{
					Submitted: audit.Submitted, CloseCount: audit.CloseNum, EntryUntilMS: audit.UntilMS,
				}
			}
		case "rejected", "rate_limited":
			return "failed", "not_executed", "remote_audit", nil
		}
	}
	return "unknown", "needs_review", "insufficient_evidence", nil
}

func reconcileOrderTargets(record approvalRecord, evidence []biz.RemoteApprovalEvidence) (string, *approvalResult) {
	if record.Action == "force_enter" {
		if len(evidence) == 1 {
			switch evidence[0].Status {
			case "hub_acknowledged":
				return "succeeded", &approvalResult{Submitted: true}
			case "hub_rejected":
				return "failed", nil
			}
		}
		return "", nil
	}
	if record.command().Action != biz.RemoteActionCloseOrder || len(record.Preview.Targets) == 0 {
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
	result := &approvalResult{}
	for _, target := range record.Preview.Targets {
		state := byOrder[target.OrderID]
		if state == "" || target.OrderID <= 0 {
			return "", nil
		}
		result.Targets = append(result.Targets, biz.RemoteCloseOutcome{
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
