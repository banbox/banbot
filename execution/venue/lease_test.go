package venue

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/internal/botlease"
)

// leaseGuard is the guard of a process of epoch 7 over a lease file with the given content ("" = no file).
func leaseGuard(t *testing.T, content string) *botlease.Guard {
	t.Helper()
	path := filepath.Join(t.TempDir(), "lease.json")
	if content != "" {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return botlease.New(path, 7, nil)
}

func leaseBody(epoch int, left time.Duration) string {
	return fmt.Sprintf(`{"epoch":%d,"expires_at_ms":%d}`, epoch, time.Now().Add(left).UnixMilli())
}

func TestLeaseAtTheSendPoint(t *testing.T) {
	for name, content := range map[string]string{"expired": leaseBody(7, -time.Minute), "missing": "", "unreadable": "{"} {
		t.Run(name, func(t *testing.T) {
			adapter := &fakeExecutionAdapter{capabilities: ledger.AdapterCapabilities{QueryClientID: true, AuthoritativeNotFound: true}}
			borrow, st := refreshBorrow(t, adapter)
			executor := borrow.Service().Executor

			executor.Lease = leaseGuard(t, leaseBody(7, time.Minute))
			// a position to reduce, then an entry resting at the venue from before the lease lapsed
			planOrder(t, st, "held", 0, ledger.Buy, ledger.EntryIntent, map[string]int64{"c": 5})
			if err := executor.Send("held", 10); err != nil {
				t.Fatal(err)
			}
			if err := executor.ApplyFill(ledger.FillReport{EventID: "held", OrderID: "held", Steps: 5, Price: intentPrice("100"), AtMS: 10}); err != nil {
				t.Fatal(err)
			}
			planOrder(t, st, "resting", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 10})
			if err := executor.Send("resting", 10); err != nil {
				t.Fatal(err)
			}
			executor.Lease = leaseGuard(t, content)

			planOrder(t, st, "entry", 2, ledger.Buy, ledger.EntryIntent, map[string]int64{"b": 5})
			err := executor.Send("entry", 11)
			if code, ok := account.RejectionCode(err); !ok || code != account.RejectEntriesClosed || !strings.Contains(err.Error(), botlease.PausedText) {
				t.Fatalf("entry without a lease: %v", err)
			}
			planOrder(t, st, "exit", 3, ledger.Sell, ledger.ExitIntent, map[string]int64{"c": 5}, reducing)
			if err := executor.Send("exit", 12); err != nil {
				t.Fatalf("exit without a lease: %v", err)
			}
			// an exit netted against another strategy raises the venue position: held by default
			planOrder(t, st, "netted", 4, ledger.Sell, ledger.ExitIntent, map[string]int64{"d": 5})
			err = executor.Send("netted", 12)
			if code, ok := account.RejectionCode(err); !ok || code != account.RejectEntriesClosed {
				t.Fatalf("netted exit without a lease: %v", err)
			}
			submits := 0
			for _, call := range adapter.calls() {
				if strings.HasPrefix(call, "Submit:") {
					submits++
				}
			}
			if submits != 3 {
				t.Fatalf("want the held and resting entries and the reducing exit sent, got %v", adapter.calls())
			}

			adapter.query = func(context.Context, string, string) (ledger.QueryResult, error) {
				return ledger.QueryResult{Found: true, Authoritative: true, Complete: true, Canceled: true, Receipt: ledger.SubmitReceipt{ExchangeID: "exchange-resting"}}, nil
			}
			if err := borrow.Service().CancelLeaseEntries(context.Background(), 13); err != nil {
				t.Fatal(err)
			}
			calls := adapter.calls()
			if !slices.Contains(calls, "Cancel:exchange-resting") || slices.Contains(calls, "Cancel:exchange-exit") {
				t.Fatalf("cancels: %v", calls)
			}
		})
	}
}

func TestSupersededProcessSendsNothing(t *testing.T) {
	adapter := &fakeExecutionAdapter{capabilities: ledger.AdapterCapabilities{QueryClientID: true, AuthoritativeNotFound: true}}
	borrow, st := refreshBorrow(t, adapter)
	executor := borrow.Service().Executor
	planOrder(t, st, "resting", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 10})
	if err := executor.Send("resting", 10); err != nil {
		t.Fatal(err)
	}
	planOrder(t, st, "exit", 2, ledger.Sell, ledger.ExitIntent, map[string]int64{"c": 5})
	before := adapter.calls()
	executor.Lease = leaseGuard(t, leaseBody(8, time.Minute))
	if err := executor.Send("exit", 11); !errors.Is(err, botlease.ErrSuperseded) {
		t.Fatalf("exit of a superseded process: %v", err)
	}
	if err := executor.Cancel("resting", 12); !errors.Is(err, botlease.ErrSuperseded) {
		t.Fatalf("cancel of a superseded process: %v", err)
	}
	if err := borrow.Service().CancelLeaseEntries(context.Background(), 13); err != nil {
		t.Fatal(err)
	}
	if got := adapter.calls(); !slices.Equal(got, before) {
		t.Fatalf("a superseded process reached the venue: %v", got[len(before):])
	}
}

func TestExpiredLeaseClosesTheEntryGate(t *testing.T) {
	b, _ := strategyService(t, true)
	ctx := context.Background()
	svc := b.Service()
	if err := b.RebalanceStrategy(strategyRequest("a", "open", 10, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "held", SignedSteps: 6}), 11); err != nil {
		t.Fatal(err)
	}
	svc.Executor.Lease = leaseGuard(t, leaseBody(7, -time.Minute))
	gate, err := svc.EntryGateStatus(ctx)
	if err != nil || gate.Open || len(gate.Reasons) != 1 || gate.Reasons[0].Code != store.GateLeaseExpired {
		t.Fatalf("gate %+v err %v", gate, err)
	}
	if _, err = b.ApplyPendingCommand(ctx, pendingCreate("new", "b"), 12); err == nil {
		t.Fatal("a new entry was admitted")
	} else if code, ok := account.RejectionCode(err); !ok || code != account.RejectEntriesClosed {
		t.Fatal(err)
	}
	if err := b.RebalanceStrategy(strategyRequest("a", "add", 20, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "held", SignedSteps: 9}), 21); err != nil {
		t.Fatal(err)
	}
	if got := gateLotSteps(t, b, "held"); got != 6 {
		t.Fatalf("the lot grew to %d without a lease", got)
	}
	if err := b.RebalanceStrategy(strategyRequest("a", "close", 30, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "held", SignedSteps: 0}), 31); err != nil {
		t.Fatal(err)
	}
	if got := gateLotSteps(t, b, "held"); got != 0 {
		t.Fatalf("the exit was held at %d", got)
	}
}

// With "all_exits" an expired lease lets every closing order through, netted ones included, and still no entry.
func TestExpiredLeaseAllExitsPolicy(t *testing.T) {
	adapter := &fakeExecutionAdapter{capabilities: ledger.AdapterCapabilities{QueryClientID: true, AuthoritativeNotFound: true}}
	borrow, st := refreshBorrow(t, adapter)
	svc := borrow.Service()
	path := leaseFileOf(t, leaseBody(7, -time.Minute))
	if err := svc.BindStrategyLeases(context.Background(), []ledger.StrategyID{"a"}, path, 7, true); err != nil {
		t.Fatal(err)
	}
	planOrder(t, st, "netted", 1, ledger.Sell, ledger.ExitIntent, map[string]int64{"a": 5})
	if err := svc.Executor.Send("netted", 11); err != nil {
		t.Fatalf("netted exit under all_exits: %v", err)
	}
	planOrder(t, st, "entry", 2, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 5})
	if code, _ := account.RejectionCode(svc.Executor.Send("entry", 12)); code != account.RejectEntriesClosed {
		t.Fatal("an entry was sent on an expired lease")
	}
}
