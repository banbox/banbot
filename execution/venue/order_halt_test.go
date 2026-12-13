package venue

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	accountpkg "github.com/banbox/banbot/execution/account"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// haltedAccount opens (or reopens, with the same paths) the account of testIntent over a SQLite store.
func haltedAccount(t *testing.T, path, leaseDir string, guard accountpkg.SubmitGuardConfig) (*accountpkg.SharedAccount, func()) {
	t.Helper()
	registry := &accountpkg.AccountRegistry{}
	owner, err := registry.Acquire(testIntent(ledger.Buy).Account)
	if err != nil {
		t.Fatal(err)
	}
	service, err := accountpkg.NewSharedAccount(owner, accountpkg.SharedExecutionOptions{StorePath: path, SenderLeaseDir: leaseDir, Adapter: &fakeExecutionAdapter{}, SubmitGuard: guard})
	if err != nil {
		registry.Close()
		t.Fatal(err)
	}
	return service, func() { registry.Close(); service.Close() }
}

func tripGuard(t *testing.T, g *accountpkg.SubmitGuard, max int) {
	t.Helper()
	now := time.Now()
	for i := 0; i <= max; i++ {
		_ = g.Admit(now.Add(time.Duration(i) * time.Millisecond))
	}
	if !g.State().Halted {
		t.Fatal("the guard did not trip")
	}
}

// halt -> restart -> still halted -> reset -> orders flow -> restart -> not halted (SQLite store).
func TestOrderHaltSurvivesRestartUntilReset(t *testing.T) {
	path, lease := filepath.Join(t.TempDir(), "execution.db"), t.TempDir()
	cfg := accountpkg.SubmitGuardConfig{MaxOrders: 3, Window: time.Minute}
	ctx := context.Background()

	first, closeFirst := haltedAccount(t, path, lease, cfg)
	tripGuard(t, first.Guard, 3)
	tripped := first.OrderHalt()
	if tripped.Reason != accountpkg.HaltReasonRate || tripped.Restored {
		t.Fatalf("tripped state %+v", tripped)
	}
	rec, err := first.AccountStore.LoadOrderHalt(ctx)
	if err != nil || !rec.Halted || rec.SinceMS != tripped.SinceMS || rec.Limit != 3 || rec.Reason != accountpkg.HaltReasonRate {
		t.Fatalf("stored state %+v (%v), want the tripped halt", rec, err)
	}
	closeFirst()

	// restart: the account is halted from the first call on
	second, closeSecond := haltedAccount(t, path, lease, cfg)
	restored := second.OrderHalt()
	if !restored.Halted || !restored.Restored || restored.SinceMS != tripped.SinceMS || restored.Limit != 3 || restored.Window != time.Minute || restored.Reason != accountpkg.HaltReasonRate {
		t.Fatalf("restored state %+v, tripped %+v", restored, tripped)
	}
	if err := second.RequireSending(true); !errors.Is(err, accountpkg.ErrOrderRateHalted) {
		t.Fatalf("command after restart = %v, want ErrOrderRateHalted", err)
	}
	var rejected *ledger.RejectedError
	if err := second.Guard.Admit(time.Now()); !errors.As(err, &rejected) || rejected.Code != accountpkg.RejectOrderHalted {
		t.Fatalf("send after restart = %v, want the halted rejection", err)
	}
	// the explicit reset: orders flow again, in this process and after the next restart
	if err := second.ResetOrderHalt(ctx, "ops"); err != nil {
		t.Fatal(err)
	}
	if err := second.Guard.Admit(time.Now()); err != nil || second.OrderHalt().Halted {
		t.Fatalf("send after reset = %v, state %+v", err, second.OrderHalt())
	}
	if err := second.RequireSending(true); err != nil {
		t.Fatal(err)
	}
	rec, err = second.AccountStore.LoadOrderHalt(ctx)
	if err != nil || rec.Halted || rec.ResetBy != "ops" || rec.ResetAtMS == 0 {
		t.Fatalf("stored state after reset %+v (%v)", rec, err)
	}
	closeSecond()
	third, closeThird := haltedAccount(t, path, lease, cfg)
	defer closeThird()
	if third.OrderHalt().Halted {
		t.Fatal("a reset halt came back after another restart")
	}
	if err := third.Guard.Admit(time.Now()); err != nil {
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
	registry := &accountpkg.AccountRegistry{}
	owner, err := registry.Acquire(testIntent(ledger.Buy).Account)
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := NewPaperAdapter(intentPrice("1000"), intentPrice("0"), intentPrice("0"))
	if err != nil {
		t.Fatal(err)
	}
	service, err := accountpkg.NewSharedAccount(owner, accountpkg.SharedExecutionOptions{Memory: true, Adapter: adapter, SubmitGuard: accountpkg.SubmitGuardConfig{MaxOrders: 2}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { registry.Close(); service.Close() })
	tripGuard(t, service.Guard, 2)
	rec, err := service.AccountStore.LoadOrderHalt(ctx)
	if err != nil || !rec.Halted || rec.Limit != 2 {
		t.Fatalf("stored state %+v (%v)", rec, err)
	}
	again := &accountpkg.SharedAccount{Owner: owner, AccountStore: service.AccountStore, Guard: accountpkg.NewSubmitGuard(accountpkg.SubmitGuardConfig{MaxOrders: 2})}
	if err := again.BindOrderHalt(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st := again.OrderHalt(); !st.Halted || !st.Restored {
		t.Fatalf("rebound guard %+v, want the stored halt", st)
	}
	if err := again.ResetOrderHalt(ctx, "ops"); err != nil || again.OrderHalt().Halted {
		t.Fatalf("reset: %v %+v", err, again.OrderHalt())
	}
	if rec, _ := again.AccountStore.LoadOrderHalt(ctx); rec.Halted {
		t.Fatalf("stored state after reset %+v", rec)
	}
	// an unreadable record: the account must not guess that it may send
	if err := service.AccountStore.SaveStrategyCheckpoint(ctx, "account-risk", store.OrderHaltCheckpoint, []byte(`{"halted":"yes"}`)); err != nil {
		t.Fatal(err)
	}
	broken := &accountpkg.SharedAccount{Owner: owner, AccountStore: service.AccountStore, Guard: accountpkg.NewSubmitGuard(accountpkg.SubmitGuardConfig{})}
	if err := broken.BindOrderHalt(context.Background()); err == nil {
		t.Fatal("an unreadable halt record did not fail the start")
	}
}

// A failed store write keeps the account halted (the reset reports the error instead of resuming on memory only).
func TestOrderHaltResetFailureKeepsHalt(t *testing.T) {
	account, _ := strategyService(t, true)
	service := account.Service()
	tripGuard(t, service.Guard, 300)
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
	server, err := hubpkg.ListenHubUnix(hubTestSocket(t), hub)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client := hubpkg.NewHubClient(server.Path)
	defer client.Close()
	ctx, key := context.Background(), account.AccountKey()
	if st, err := client.OrderHaltStatus(ctx, key); err != nil || st.Halted {
		t.Fatalf("fresh account %+v %v", st, err)
	}
	tripGuard(t, account.Service().SubmitGuard(), accountpkg.DefaultSubmitGuard.MaxOrders)
	st, err := client.OrderHaltStatus(ctx, key)
	if err != nil || !st.Halted || st.Reason != accountpkg.HaltReasonRate {
		t.Fatalf("halted account %+v %v", st, err)
	}
	if err := client.ResetOrderHalt(ctx, key, "ops"); err != nil {
		t.Fatal(err)
	}
	if st, err := client.OrderHaltStatus(ctx, key); err != nil || st.Halted {
		t.Fatalf("after reset %+v %v", st, err)
	}
}
