package live

import (
	"database/sql"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banexg/errs"
)

const crashedApprovalID = "0123456789abcdef0123456789abcdef"

func claimApprovalFixture(t *testing.T, h *apiHandlers, id, action string) approvalRecord {
	t.Helper()
	record := journalApprovalFixture(id)
	record.Node, record.Account, record.Applicant = h.approvals.policy.Node, "acc", "trader"
	record.Actor, record.Action, record.Approver = "trader/test-client", action, "approver"
	record.Command = approvalCommand{}
	record = createJournalFixture(t, h.approvals.store, record)
	record.Status = "dispatching"
	if err := h.approvals.store.transition(record, "pending", nil); err != nil {
		t.Fatal(err)
	}
	claimed, err := h.approvals.store.get(record.Node, record.Account, id)
	if err != nil {
		t.Fatal(err)
	}
	return claimed
}

func TestApprovalReconcileProcessCrash(t *testing.T) {
	const childDir = "BANBOT_TEST_CRASHED_APPROVAL_DIR"
	if dir := os.Getenv(childDir); dir != "" {
		_, h := liveMCPTestAppInDir(t, liveApprovalTestConfig(), dir)
		guard, err := h.approvals.claimDispatchGuard(crashedApprovalID)
		if err != nil {
			t.Fatal(err)
		}
		record := claimApprovalFixture(t, h, crashedApprovalID, "force_enter")
		// Age the journal as though the process was down for the timeout.
		record.DispatchedAtMS = time.Now().Add(-approvalDispatchTimeout - time.Second).UnixMilli()
		if err := updateApprovalFixture(h.approvals.store, record); err != nil {
			t.Fatal(err)
		}
		if _, err := guard.Stat(); err != nil {
			t.Fatal(err)
		}
		os.Exit(23)
	}

	dir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestApprovalReconcileProcessCrash$")
	cmd.Env = append(os.Environ(), childDir+"="+dir)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 23 {
		t.Fatalf("crash fixture: %v, %s", err, output)
	}
	_, h := liveMCPTestAppInDir(t, liveApprovalTestConfig(), dir)
	store := h.approvals.store
	record, err := store.get(h.approvals.policy.Node, "acc", crashedApprovalID)
	if err != nil || record.Status != "dispatching" {
		t.Fatalf("crash journal = %+v, %v", record, err)
	}
	pending := record
	pending.Status, pending.DispatchedAtMS = "pending", 0
	pending.ID, pending.IdempotencyKey = "11111111111111111111111111111111", "new-operation"
	pending.ExpiresAtMS = time.Now().Add(time.Minute).UnixMilli()
	pending = createJournalFixture(t, store, pending)
	pending.Status = "dispatching"
	limit := approvalDispatchLimits{MaxInFlight: 1}
	if err := store.transition(pending, "pending", &limit); !errors.Is(err, errApprovalLimit) {
		t.Fatalf("crashed claim must initially occupy its slot: %v", err)
	}
	h.startApprovalReconciliation(time.Hour)
	deadline := time.Now().Add(3 * time.Second)
	for {
		record, err = store.get(record.Node, record.Account, record.ID)
		if err != nil {
			t.Fatal(err)
		}
		if record.Status == "unknown" && record.Reconciliation != nil && record.Reconciliation.Conclusion == "needs_review" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("startup reconciliation = %+v", record)
		}
		time.Sleep(10 * time.Millisecond)
	}
	limits := approvalDispatchLimits{MaxInFlight: 1, MaxCalls: 1, Window: time.Hour}
	if err := store.transition(pending, "pending", &limits); !errors.Is(err, errApprovalLimit) {
		t.Fatalf("dispatch rate budget was incorrectly released: %v", err)
	}
	if err := store.transition(pending, "pending", &limit); err != nil {
		t.Fatalf("stale concurrency slot was not released: %v", err)
	}
	duplicate, err := store.getByKey(record)
	if err != nil || duplicate.Status != "unknown" || duplicate.ID != record.ID {
		t.Fatalf("lost durable idempotency: %+v, %v", duplicate, err)
	}
	if err := store.transition(record, "pending", &limit); !errors.Is(err, errApprovalConflict) {
		t.Fatalf("crashed dispatch became replayable: %v", err)
	}
}

func updateApprovalFixture(store *approvalStore, record approvalRecord) error {
	return store.write(func(tx *sql.Tx) error { return updateApproval(tx, record) })
}

func TestApprovalReconcilePeriodicActiveGuard(t *testing.T) {
	dir := t.TempDir()
	_, worker := liveMCPTestAppInDir(t, liveApprovalTestConfig(), dir)
	_, reader := liveMCPTestAppInDir(t, liveApprovalTestConfig(), dir)
	guard, err := worker.approvals.claimDispatchGuard(crashedApprovalID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = guard.Close() })
	record := claimApprovalFixture(t, worker, crashedApprovalID, "close_order")
	if got := reader.reconcileApprovals(time.Now(), 0); got != 0 {
		t.Fatalf("unexpected cursor %d", got)
	}
	record.DispatchedAtMS = time.Now().Add(-approvalDispatchTimeout - time.Second).UnixMilli()
	if err := updateApprovalFixture(worker.approvals.store, record); err != nil {
		t.Fatal(err)
	}
	reader.reconcileApprovals(time.Now(), 0)
	active, err := reader.approvals.store.get(record.Node, record.Account, record.ID)
	if err != nil || active.Status != "dispatching" {
		t.Fatalf("another process's active dispatch was reconciled: %+v, %v", active, err)
	}
	// Start the periodic worker while the guard is held, then let a later tick recover.
	reader.startApprovalReconciliation(10 * time.Millisecond)
	time.Sleep(30 * time.Millisecond)
	if err := guard.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		resolved, err := reader.approvals.store.get(record.Node, record.Account, record.ID)
		if err != nil {
			t.Fatal(err)
		}
		if resolved.Status == "unknown" && resolved.Reconciliation != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("periodic reconciliation = %+v", resolved)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestApprovalReconcileVerification(t *testing.T) {
	dir := t.TempDir()
	app, h := liveMCPTestAppInDir(t, liveApprovalTestConfig(), dir)
	other, _ := liveMCPTestAppInDir(t, liveApprovalTestConfig(), dir)
	record := claimApprovalFixture(t, h, crashedApprovalID, "force_enter")
	h.reconcileApprovals(time.UnixMilli(record.DispatchedAtMS).Add(approvalDispatchTimeout), 0)
	suffix := "/" + record.ID + "/verify"
	cases := []struct {
		user, account, password, path string
		status                        int
	}{
		{"", "acc", liveApprovalPassword, suffix, http.StatusUnauthorized},
		{"trader", "acc", "requester-password", suffix, http.StatusForbidden},
		{"foreign-admin", "foreign", liveApprovalPassword, suffix, http.StatusNotFound},
		{"approver", "acc", "wrong", suffix, http.StatusUnauthorized},
		{"approver", "acc", liveApprovalPassword, "/..%2F..%2Fapprove/verify", http.StatusNotFound},
	}
	for _, tc := range cases {
		if code, raw := liveApprovalRequest(t, app, http.MethodPost, tc.path, tc.user, tc.account, tc.password); code != tc.status {
			t.Fatalf("verify as %q in %q (%s) returned %d, %s", tc.user, tc.account, tc.path, code, raw)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "mcp-approvals.block"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	codes := make(chan int, 2)
	go func() {
		code, _ := liveApprovalRequest(t, app, http.MethodPost, suffix, "approver", "acc", liveApprovalPassword)
		codes <- code
	}()
	go func() {
		code, _ := liveApprovalRequest(t, other, http.MethodPost, suffix, "approver", "acc", liveApprovalPassword)
		codes <- code
	}()
	first, second := <-codes, <-codes
	if min(first, second) != http.StatusOK || max(first, second) != http.StatusConflict {
		t.Fatalf("concurrent verify returned %d, %d", first, second)
	}
	verified := getLiveApproval(t, app, record.ID)
	outcome, _ := verified["reconciliation"].(map[string]any)
	if verified["status"] != "unknown" || outcome["conclusion"] != "needs_review" || outcome["verified_by"] != "approver" {
		t.Fatalf("verification view = %+v", verified)
	}
	var count int
	if err := h.approvals.store.db.QueryRow(`SELECT count(*) FROM approval_verification_audit
		WHERE node=? AND account=? AND approval_id=? AND verifier=? AND verified_at>0`,
		record.Node, record.Account, record.ID, "approver").Scan(&count); err != nil || count != 1 {
		t.Fatalf("verification audit rows = %d, %v", count, err)
	}
}

func TestApprovalReconcileRemoteCommandOutcome(t *testing.T) {
	_, h := liveMCPTestApp(t, liveApprovalTestConfig())
	seedLiveApprovalOrders(h, &liveMCPOrderManager{})
	record := claimApprovalFixture(t, h, crashedApprovalID, "resume_entries")
	record.Command.Enable = true
	if err := updateApprovalFixture(h.approvals.store, record); err != nil {
		t.Fatal(err)
	}
	h.deps.Core.SetNoEnterUntil(record.Account, h.nowMS()+60_000)
	allow := func() *errs.Error { return nil }
	boundary := func(biz.RemoteMCPDispatchState) *errs.Error { return nil }
	if _, err := h.remote.DispatchApprovedMCP(record.command(), record.ID, nil, allow, allow, boundary); err != nil {
		t.Fatal(err)
	}
	// A later operator changed the account state. Reconciliation only reads.
	currentPause := h.nowMS() + 120_000
	h.deps.Core.SetNoEnterUntil(record.Account, currentPause)
	h.reconcileApprovals(time.Now(), 0)
	resolved, err := h.approvals.store.get(record.Node, record.Account, record.ID)
	if err != nil || resolved.Status != "succeeded" || resolved.Reconciliation == nil ||
		resolved.Reconciliation.Source != "remote_idempotency" || h.remote.EntryPauseUntil(record.Account) != currentPause {
		t.Fatalf("idempotency reconciliation = %+v, %v", resolved, err)
	}
}

func TestApprovalReconcileAuditAfterRestart(t *testing.T) {
	for _, tc := range []struct {
		name, status, conclusion string
		deny                     bool
	}{
		{"applied", "succeeded", "executed", false},
		{"rejected", "failed", "not_executed", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			_, original := liveMCPTestAppInDir(t, liveApprovalTestConfig(), dir)
			seedLiveApprovalOrders(original, &liveMCPOrderManager{})
			record := claimApprovalFixture(t, original, crashedApprovalID, "resume_entries")
			record.Command.Enable = true
			if err := updateApprovalFixture(original.approvals.store, record); err != nil {
				t.Fatal(err)
			}
			check := func() *errs.Error {
				if tc.deny {
					return errs.NewMsg(errs.CodeParamInvalid, "test refusal before command dispatch")
				}
				return nil
			}
			boundary := func(biz.RemoteMCPDispatchState) *errs.Error { return nil }
			_, dispatchErr := original.remote.DispatchApprovedMCP(record.command(), record.ID, nil, check, check, boundary)
			if (dispatchErr != nil) != tc.deny {
				t.Fatalf("dispatch = %v", dispatchErr)
			}
			audit, err := original.remote.RemoteAudit(biz.RemoteAuditFilter{Account: record.Account})
			if err != nil || len(audit) != 1 || audit[0].ApprovalID != record.ID {
				t.Fatalf("audit = %+v, %v", audit, err)
			}
			app, restarted := liveMCPTestAppInDir(t, liveApprovalTestConfig(), dir)
			restarted.reconcileApprovals(time.Now(), 0)
			resolved, err := restarted.approvals.store.get(record.Node, record.Account, record.ID)
			if err != nil || resolved.Status != tc.status || resolved.Reconciliation == nil ||
				resolved.Reconciliation.Source != "remote_audit" || resolved.Reconciliation.Conclusion != tc.conclusion {
				t.Fatalf("audit reconciliation = %+v, %v", resolved, err)
			}
			requester, ctx := liveMCPSession(t, app, record.Applicant, record.Account)
			_, failed, raw := callLiveMCP(t, ctx, requester, "query_audit", nil)
			if failed || strings.Contains(raw, record.ID) {
				t.Fatalf("MCP audit returned private approval ID: %s", raw)
			}
			_, failed, raw = callLiveMCP(t, ctx, requester, "get_operation", map[string]any{"id": record.ID})
			if failed || !strings.Contains(raw, tc.conclusion) {
				t.Fatalf("MCP operation omitted conclusion: %s", raw)
			}
		})
	}
}

func TestApprovalReconcileOrderTargets(t *testing.T) {
	record := approvalRecord{Action: "close_all_orders", Preview: approvalPreview{
		Targets: []approvalTarget{{OrderID: 1, Pair: "ETH/USDT"}, {OrderID: 2, Pair: "ETH/USDT"}},
	}}
	evidence := []biz.RemoteApprovalEvidence{
		{OrderID: 1, Status: "hub_acknowledged"},
		{OrderID: 2, Status: "hub_pending"},
	}
	if status, _ := reconcileOrderTargets(record, evidence); status != "" {
		t.Fatalf("incomplete evidence concluded %q", status)
	}
	evidence[1].Status = "hub_rejected"
	status, result := reconcileOrderTargets(record, evidence)
	if status != "partial" || result.CloseCount != 1 || result.FailedCount != 1 || len(result.Targets) != 2 {
		t.Fatalf("mixed evidence = %s, %+v", status, result)
	}
	evidence[0].Status = "hub_rejected"
	if status, _ := reconcileOrderTargets(record, evidence); status != "failed" {
		t.Fatalf("rejected evidence concluded %q", status)
	}
}

// A reader may hold a record that says "dispatching" from before the dispatch finished: the goroutine commits the
// receipt and then leaves the active set. Judging that stale copy against the active set reported a finished
// dispatch as interrupted; the status must come from the current row.
func TestApprovalViewOfStaleDispatchingRecordUsesCurrentRow(t *testing.T) {
	_, h := liveMCPTestApp(t, liveApprovalTestConfig())
	a := h.approvals
	stale := claimApprovalFixture(t, h, "fedcba9876543210fedcba9876543210", "pause_entries")
	if status, reason := a.operationStatus(stale); status != "unknown" || reason != "dispatch_interrupted" {
		t.Fatalf("a dispatching row without a running dispatch is interrupted: %s %s", status, reason)
	}
	done := stale
	done.Status, done.CompletedAtMS = "succeeded", time.Now().UnixMilli()
	if err := a.store.transition(done, "dispatching", nil); err != nil {
		t.Fatal(err)
	}
	if status, reason := a.operationStatus(stale); status != "succeeded" || reason != "" {
		t.Fatalf("stale dispatching copy of a finished approval: %s %s", status, reason)
	}
	if view := a.view(stale); view["status"] != "succeeded" || view["completed_at_ms"] == nil {
		t.Fatalf("view of a stale copy: %v", view)
	}
}
