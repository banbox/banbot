package venue

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/botlease"
)

func leaseFileOf(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "lease.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// An owner that hosts no lease of its own (an external Hub) enforces the lease a robot bound for its strategy:
// an expired one refuses its entries and cancels its resting ones; reductions and other strategies go on.
func TestBoundStrategyLeaseAtTheOwner(t *testing.T) {
	adapter := &fakeExecutionAdapter{capabilities: ledger.AdapterCapabilities{QueryClientID: true, AuthoritativeNotFound: true}}
	borrow, st := refreshBorrow(t, adapter)
	svc := borrow.Service()
	ctx := context.Background()
	path := leaseFileOf(t, leaseBody(7, time.Minute))
	if err := svc.BindStrategyLeases(ctx, []ledger.StrategyID{"a"}, path, 7, false); err != nil {
		t.Fatal(err)
	}
	planOrder(t, st, "resting", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 10})
	if err := svc.Executor.Send("resting", 10); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(leaseBody(7, -time.Minute)), 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond) // the guard caches a read for a second
	planOrder(t, st, "entry", 2, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 5})
	err := svc.Executor.Send("entry", 11)
	if code, ok := account.RejectionCode(err); !ok || code != account.RejectEntriesClosed {
		t.Fatalf("entry of an expired strategy: %v", err)
	}
	planOrder(t, st, "other", 3, ledger.Buy, ledger.EntryIntent, map[string]int64{"b": 5})
	if err := svc.Executor.Send("other", 12); err != nil {
		t.Fatalf("another strategy was held back: %v", err)
	}
	adapter.query = func(context.Context, string, string) (ledger.QueryResult, error) {
		return ledger.QueryResult{Found: true, Authoritative: true, Complete: true, Canceled: true, Receipt: ledger.SubmitReceipt{ExchangeID: "exchange-resting"}}, nil
	}
	if err := svc.CancelLeaseEntries(ctx, 13); err != nil {
		t.Fatal(err)
	}
	calls := adapter.calls()
	if !slices.Contains(calls, "Cancel:exchange-resting") || slices.Contains(calls, "Cancel:exchange-other") {
		t.Fatalf("cancels: %v", calls)
	}
}

// Another epoch in the file means the bot was placed elsewhere: nothing of the strategy is sent, exits included;
// a binding of an older placement is refused.
func TestSupersededStrategyLease(t *testing.T) {
	adapter := &fakeExecutionAdapter{capabilities: ledger.AdapterCapabilities{QueryClientID: true, AuthoritativeNotFound: true}}
	borrow, st := refreshBorrow(t, adapter)
	svc := borrow.Service()
	ctx := context.Background()
	path := leaseFileOf(t, leaseBody(8, time.Minute))
	if err := svc.BindStrategyLeases(ctx, []ledger.StrategyID{"a"}, path, 7, false); err != nil {
		t.Fatal(err)
	}
	planOrder(t, st, "exit", 1, ledger.Sell, ledger.ExitIntent, map[string]int64{"a": 5})
	before := adapter.calls()
	err := svc.Executor.Send("exit", 11)
	if code, ok := account.RejectionCode(err); !ok || code != account.RejectEntriesClosed || !strings.Contains(err.Error(), "superseded") {
		t.Fatalf("exit of a superseded strategy: %v", err)
	}
	if got := adapter.calls(); !slices.Equal(got, before) {
		t.Fatalf("a superseded strategy reached the venue: %v", got[len(before):])
	}
	if err := svc.BindStrategyLeases(ctx, []ledger.StrategyID{"a"}, path, 9, false); err != nil {
		t.Fatal(err)
	}
	if err := svc.BindStrategyLeases(ctx, []ledger.StrategyID{"a"}, path, 7, false); !errors.Is(err, botlease.ErrSuperseded) {
		t.Fatalf("an older placement bound over a newer one: %v", err)
	}
}
