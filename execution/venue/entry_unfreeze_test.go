package venue

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// The lift count orders entry commands against unfreezes: it survives a restart, only a lift of a frozen account
// advances it, and it needs no clock.
func TestRiskLiftCountSurvivesRestart(t *testing.T) {
	dir, leases := t.TempDir(), t.TempDir()
	ctx := context.Background()
	open := func() (*account.SharedAccount, func()) {
		registry := &account.AccountRegistry{}
		owner, err := registry.Acquire(testIntent(ledger.Buy).Account)
		if err != nil {
			t.Fatal(err)
		}
		adapter, err := NewPaperAdapter(intentPrice("1000"), intentPrice("0"), intentPrice("0"))
		if err != nil {
			t.Fatal(err)
		}
		svc, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{Adapter: adapter, AuthoritativeSnapshot: true, StorePath: filepath.Join(dir, "execution.db"), SenderLeaseDir: leases})
		if err != nil {
			t.Fatal(err)
		}
		return svc, func() { registry.Close(); svc.Close() }
	}
	lifts := func(svc *account.SharedAccount) uint64 {
		snapshot, err := svc.AccountStore.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return *snapshot.RiskLifts
	}
	svc, closeFn := open()
	if lifts(svc) != 0 {
		t.Fatal("a new account has lifted nothing")
	}
	if err := svc.FreezeFailure(ctx, "test", 5); err != nil {
		t.Fatal(err)
	}
	if lifts(svc) != 0 {
		t.Fatal("a freeze is not a lift")
	}
	closeFn()
	// a reconciliation after a restart lifts the freeze
	svc, closeFn = open()
	if _, err := svc.AccountStore.Reconcile(ctx, store.AccountReconciliation{ID: "lift", AtMS: 9}); err != nil {
		t.Fatal(err)
	}
	// a reconciliation of an account that is not frozen lifts nothing
	if _, err := svc.AccountStore.Reconcile(ctx, store.AccountReconciliation{ID: "routine", AtMS: 10}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := svc.AccountStore.Snapshot(ctx)
	if err != nil || snapshot.RiskFrozen || *snapshot.RiskLifts != 1 {
		t.Fatalf("frozen=%v lifts=%v %v", snapshot.RiskFrozen, snapshot.RiskLifts, err)
	}
	closeFn()
	svc, closeFn = open()
	defer closeFn()
	lift, err := svc.AccountStore.LoadRiskLift(ctx)
	if err != nil || lift.Count != 1 || lift.LiftedMS != 9 || lifts(svc) != 1 {
		t.Fatalf("lift %+v %v", lift, err)
	}
}
