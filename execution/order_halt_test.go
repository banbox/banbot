package execution

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

// haltedAccount opens (or reopens, with the same paths) the account of testIntent over a SQLite store.
func haltedAccount(t *testing.T, path, leaseDir string, guard SubmitGuardConfig) (*SharedAccount, func()) {
	t.Helper()
	registry := &AccountRegistry{}
	owner, err := registry.Acquire(testIntent(Buy).Account)
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewSharedAccount(owner, SharedExecutionOptions{StorePath: path, SenderLeaseDir: leaseDir, Adapter: &fakeExecutionAdapter{}, SubmitGuard: guard})
	if err != nil {
		registry.Close()
		t.Fatal(err)
	}
	return service, func() { registry.Close(); service.Close() }
}

func tripGuard(t *testing.T, g *SubmitGuard, max int) {
	t.Helper()
	now := time.Now()
	for i := 0; i <= max; i++ {
		_ = g.admit(now.Add(time.Duration(i) * time.Millisecond))
	}
	if !g.State().Halted {
		t.Fatal("the guard did not trip")
	}
}

// halt -> restart -> still halted -> reset -> orders flow -> restart -> not halted (SQLite store).
func TestOrderHaltSurvivesRestartUntilReset(t *testing.T) {
	path, lease := filepath.Join(t.TempDir(), "execution.db"), t.TempDir()
	cfg := SubmitGuardConfig{MaxOrders: 3, Window: time.Minute}
	ctx := context.Background()

	first, closeFirst := haltedAccount(t, path, lease, cfg)
	tripGuard(t, first.guard, 3)
	tripped := first.OrderHalt()
	if tripped.Reason != HaltReasonRate || tripped.Restored {
		t.Fatalf("tripped state %+v", tripped)
	}
	rec, err := first.store.loadOrderHalt(ctx)
	if err != nil || !rec.Halted || rec.SinceMS != tripped.SinceMS || rec.Limit != 3 || rec.Reason != HaltReasonRate {
		t.Fatalf("stored state %+v (%v), want the tripped halt", rec, err)
	}
	closeFirst()

	// restart: the account is halted from the first call on
	second, closeSecond := haltedAccount(t, path, lease, cfg)
	restored := second.OrderHalt()
	if !restored.Halted || !restored.Restored || restored.SinceMS != tripped.SinceMS || restored.Limit != 3 || restored.Window != time.Minute || restored.Reason != HaltReasonRate {
		t.Fatalf("restored state %+v, tripped %+v", restored, tripped)
	}
	if err := second.requireSending(true); !errors.Is(err, ErrOrderRateHalted) {
		t.Fatalf("command after restart = %v, want ErrOrderRateHalted", err)
	}
	var rejected *RejectedError
	if err := second.guard.admit(time.Now()); !errors.As(err, &rejected) || rejected.Code != RejectOrderHalted {
		t.Fatalf("send after restart = %v, want the halted rejection", err)
	}
	// the explicit reset: orders flow again, in this process and after the next restart
	if err := second.ResetOrderHalt(ctx, "ops"); err != nil {
		t.Fatal(err)
	}
	if err := second.guard.admit(time.Now()); err != nil || second.OrderHalt().Halted {
		t.Fatalf("send after reset = %v, state %+v", err, second.OrderHalt())
	}
	if err := second.requireSending(true); err != nil {
		t.Fatal(err)
	}
	rec, err = second.store.loadOrderHalt(ctx)
	if err != nil || rec.Halted || rec.ResetBy != "ops" || rec.ResetAtMS == 0 {
		t.Fatalf("stored state after reset %+v (%v)", rec, err)
	}
	closeSecond()
	third, closeThird := haltedAccount(t, path, lease, cfg)
	defer closeThird()
	if third.OrderHalt().Halted {
		t.Fatal("a reset halt came back after another restart")
	}
	if err := third.guard.admit(time.Now()); err != nil {
		t.Fatal(err)
	}
	// resetting an account that is not halted changes nothing
	if err := third.ResetOrderHalt(ctx, "ops"); err != nil {
		t.Fatal(err)
	}
}

// The memory store keeps the same record; a guard bound to the same store (the restart of the account over a
// surviving store) comes back halted, the reset clears it, an unreadable record fails closed.
func TestOrderHaltMemoryStore(t *testing.T) {
	ctx := context.Background()
	registry := &AccountRegistry{}
	owner, err := registry.Acquire(testIntent(Buy).Account)
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := NewPaperAdapter(intentPrice("1000"), intentPrice("0"), intentPrice("0"))
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewSharedAccount(owner, SharedExecutionOptions{Memory: true, Adapter: adapter, SubmitGuard: SubmitGuardConfig{MaxOrders: 2}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { registry.Close(); service.Close() })
	tripGuard(t, service.guard, 2)
	rec, err := service.store.loadOrderHalt(ctx)
	if err != nil || !rec.Halted || rec.Limit != 2 {
		t.Fatalf("stored state %+v (%v)", rec, err)
	}
	again := &SharedAccount{owner: owner, store: service.store, guard: NewSubmitGuard(SubmitGuardConfig{MaxOrders: 2})}
	if err := again.bindOrderHalt(); err != nil {
		t.Fatal(err)
	}
	if st := again.OrderHalt(); !st.Halted || !st.Restored {
		t.Fatalf("rebound guard %+v, want the stored halt", st)
	}
	if err := again.ResetOrderHalt(ctx, "ops"); err != nil || again.OrderHalt().Halted {
		t.Fatalf("reset: %v %+v", err, again.OrderHalt())
	}
	if rec, _ := again.store.loadOrderHalt(ctx); rec.Halted {
		t.Fatalf("stored state after reset %+v", rec)
	}
	// an unreadable record: the account must not guess that it may send
	if err := service.store.SaveStrategyCheckpoint(ctx, "account-risk", orderHaltCheckpoint, []byte(`{"halted":"yes"}`)); err != nil {
		t.Fatal(err)
	}
	broken := &SharedAccount{owner: owner, store: service.store, guard: NewSubmitGuard(SubmitGuardConfig{})}
	if err := broken.bindOrderHalt(); err == nil {
		t.Fatal("an unreadable halt record did not fail the start")
	}
}

// A failed store write keeps the account halted (the reset reports the error instead of resuming on memory only).
func TestOrderHaltResetFailureKeepsHalt(t *testing.T) {
	account, _ := strategyService(t, true)
	service := account.service
	tripGuard(t, service.guard, 300)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := service.ResetOrderHalt(ctx, "ops"); err == nil || !service.OrderHalt().Halted {
		t.Fatalf("reset with a dead context = %v, halted=%v", err, service.OrderHalt().Halted)
	}
	if err := service.ResetOrderHalt(context.Background(), "ops"); err != nil || service.OrderHalt().Halted {
		t.Fatalf("reset = %v", err)
	}
}

// The Hub RPC reads and resets the order halt of its account.
func TestHubOrderHaltRPC(t *testing.T) {
	hub, account, _ := policyCancelHub(t, false)
	server, err := ListenHubUnix(hubTestSocket(t), hub)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client := NewHubClient(server.path)
	defer client.Close()
	ctx, key := context.Background(), account.AccountKey()
	if st, err := client.OrderHaltStatus(ctx, key); err != nil || st.Halted {
		t.Fatalf("fresh account %+v %v", st, err)
	}
	tripGuard(t, account.Service().SubmitGuard(), DefaultSubmitGuard.MaxOrders)
	st, err := client.OrderHaltStatus(ctx, key)
	if err != nil || !st.Halted || st.Reason != HaltReasonRate {
		t.Fatalf("halted account %+v %v", st, err)
	}
	if err := client.ResetOrderHalt(ctx, key, "ops"); err != nil {
		t.Fatal(err)
	}
	if st, err := client.OrderHaltStatus(ctx, key); err != nil || st.Halted {
		t.Fatalf("after reset %+v %v", st, err)
	}
}
