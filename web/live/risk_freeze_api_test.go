package live

import (
	"context"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/testkit"
)

// The dashboard shows why an account is frozen; an administrator who re-enters the password lifts the freeze,
// but only when the account reconciles with the venue.
func TestRiskFreezeStatusAndUnfreeze(t *testing.T) {
	ctx := context.Background()
	app, h, _ := realApprovalApp(t, realApprovalConfig(), realOpts{})
	clock := time.Now()
	h.Remote.Now = func() time.Time { clock = clock.Add(time.Minute); return clock }
	dir := t.TempDir()
	key := ledger.AccountKey{VenueSessionIdentity: "dashboard", Account: "acc", SettlementDomain: "USDT"}
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(key)
	if err != nil {
		t.Fatal(err)
	}
	paper, err := testkit.NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	service, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{
		StorePath: filepath.Join(dir, "ledger.db"), SenderLeaseDir: dir, Adapter: paper, AuthoritativeSnapshot: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { registry.Close(); _ = service.Close() })
	borrow := service.Borrow()
	t.Cleanup(borrow.Release)
	h.Deps.SharedExecution = borrow
	// the ledger starts with the venue's cash, so the account reconciles
	cash := dnum.NewFromInt(1000)
	if _, err := service.Store().ApplyCashEvent(ctx, ledger.CashEvent{ID: "opening", Kind: ledger.Reconciliation,
		AccountDelta: cash, Postings: []ledger.CashPosting{{Amount: cash}}, AtMS: 1}); err != nil {
		t.Fatal(err)
	}

	const path = "/api/bot/risk_freeze"
	call := func(method, user string, body map[string]any, want int) (map[string]any, string) {
		t.Helper()
		code, out, raw := jsonRequest(t, app, method, path, user, body)
		if code != want {
			t.Fatalf("%s as %s: %d %s", method, user, code, raw)
		}
		return out, raw
	}
	if out, _ := call(http.MethodGet, "approver", nil, http.StatusOK); out["frozen"] != false || out["can_unfreeze"] != false {
		t.Fatalf("healthy account: %v", out)
	}
	if err := borrow.FreezeFailure("private-periodic-reconcile/1", 5000); err != nil {
		t.Fatal(err)
	}
	out, _ := call(http.MethodGet, "approver", nil, http.StatusOK)
	if out["frozen"] != true || out["can_unfreeze"] != true || out["since_ms"] != float64(5000) ||
		!strings.Contains(out["source"].(string), "private-periodic-reconcile/1") {
		t.Fatalf("frozen account: %v", out)
	}
	if out, _ := call(http.MethodGet, "reader", nil, http.StatusOK); out["can_unfreeze"] != false {
		t.Fatalf("a reader may not unfreeze: %v", out)
	}
	call(http.MethodPost, "reader", map[string]any{"password": "private-password"}, http.StatusForbidden)
	call(http.MethodPost, "approver", map[string]any{"password": ""}, http.StatusBadRequest)
	call(http.MethodPost, "approver", map[string]any{"password": "wrong"}, http.StatusUnauthorized)

	// a real cash difference must keep the account frozen
	if _, err := service.Store().ApplyCashEvent(ctx, ledger.CashEvent{ID: "manual-withdrawal", Kind: ledger.ExternalCashChange,
		AccountDelta: dnum.NewFromInt(-5), Postings: []ledger.CashPosting{{Amount: dnum.NewFromInt(-5)}}, AtMS: 6000}); err != nil {
		t.Fatal(err)
	}
	if _, raw := call(http.MethodPost, "approver", map[string]any{"password": liveApprovalPassword}, http.StatusConflict); !strings.Contains(raw, "cash mismatch") {
		t.Fatalf("refusal does not say why: %s", raw)
	}
	if out, _ := call(http.MethodGet, "approver", nil, http.StatusOK); out["frozen"] != true {
		t.Fatal("a refused unfreeze lifted the freeze")
	}
	if _, err := service.Store().ApplyCashEvent(ctx, ledger.CashEvent{ID: "manual-deposit", Kind: ledger.ExternalCashChange,
		AccountDelta: dnum.NewFromInt(5), Postings: []ledger.CashPosting{{Amount: dnum.NewFromInt(5)}}, AtMS: 7000}); err != nil {
		t.Fatal(err)
	}
	if out, _ := call(http.MethodPost, "approver", map[string]any{"password": liveApprovalPassword}, http.StatusOK); out["frozen"] != false {
		t.Fatalf("still frozen: %v", out)
	}
	if snapshot, err := borrow.Snapshot(ctx); err != nil || snapshot.RiskFrozen {
		t.Fatal(snapshot.RiskFrozen, err)
	}
	code, _, audit := jsonRequest(t, app, http.MethodGet, "/api/bot/remote_audit?action=unfreeze_risk", "approver", nil)
	if code != http.StatusOK || !strings.Contains(audit, `"unfreeze_risk"`) {
		t.Fatalf("audit %d %s", code, audit)
	}

	// alignment with the exchange: administrator only, the password again, and exactly the previewed facts
	if err := borrow.FreezeFailure("private-external/manual", 8000); err != nil {
		t.Fatal(err)
	}
	const alignPath = "/api/bot/risk_freeze/align"
	align := func(method, user string, body map[string]any, want int) map[string]any {
		t.Helper()
		code, out, raw := jsonRequest(t, app, method, alignPath, user, body)
		if code != want {
			t.Fatalf("%s align as %s: %d %s", method, user, code, raw)
		}
		return out
	}
	align(http.MethodGet, "reader", nil, http.StatusForbidden)
	preview := align(http.MethodGet, "approver", nil, http.StatusOK)
	digest, _ := preview["digest"].(string)
	if digest == "" || preview["applied"] != false {
		t.Fatalf("preview: %v", preview)
	}
	align(http.MethodPost, "reader", map[string]any{"password": "private-password", "digest": digest}, http.StatusForbidden)
	align(http.MethodPost, "approver", map[string]any{"password": "wrong", "digest": digest}, http.StatusUnauthorized)
	align(http.MethodPost, "approver", map[string]any{"password": liveApprovalPassword}, http.StatusBadRequest)
	if out := align(http.MethodPost, "approver", map[string]any{"password": liveApprovalPassword, "digest": "stale"}, http.StatusOK); out["applied"] != false {
		t.Fatalf("a stale preview was applied: %v", out)
	}
	if out := align(http.MethodPost, "approver", map[string]any{"password": liveApprovalPassword, "digest": digest}, http.StatusOK); out["applied"] != true {
		t.Fatalf("not applied: %v", out)
	}
	if snapshot, err := borrow.Snapshot(ctx); err != nil || snapshot.RiskFrozen {
		t.Fatal(snapshot.RiskFrozen, err)
	}
	code, _, audit = jsonRequest(t, app, http.MethodGet, "/api/bot/remote_audit?action=align_exchange", "approver", nil)
	if code != http.StatusOK || !strings.Contains(audit, `"align_exchange"`) {
		t.Fatalf("audit %d %s", code, audit)
	}
}
