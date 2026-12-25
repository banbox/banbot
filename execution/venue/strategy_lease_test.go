package venue

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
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

// A binding goes when it guards nothing: another bot's lease file replaces it whatever its epoch, a long lapsed
// one of a flat strategy is released, and one whose strategy still has a resting order stays.
func TestStrategyLeaseBindingsAreRemoved(t *testing.T) {
	adapter := &fakeExecutionAdapter{capabilities: ledger.AdapterCapabilities{QueryClientID: true, AuthoritativeNotFound: true}}
	borrow, st := refreshBorrow(t, adapter)
	svc := borrow.Service()
	ctx := context.Background()
	expired := leaseFileOf(t, leaseBody(9, -time.Minute))
	if err := svc.BindStrategyLeases(ctx, []ledger.StrategyID{"a", "flat"}, expired, 9, false); err != nil {
		t.Fatal(err)
	}
	// another bot reusing the ids, with a lower epoch of its own file
	if err := svc.BindStrategyLeases(ctx, []ledger.StrategyID{"a"}, leaseFileOf(t, leaseBody(2, time.Minute)), 2, false); err != nil {
		t.Fatal(err)
	}
	// a lapsed lease does not replace a binding that is valid
	if err := svc.BindStrategyLeases(ctx, []ledger.StrategyID{"a"}, expired, 9, false); !errors.Is(err, account.ErrLeaseBound) {
		t.Fatalf("replaced a live binding: %v", err)
	}
	planOrder(t, st, "working", 1, ledger.Sell, ledger.ExitIntent, map[string]int64{"a": 5})
	bound := func() []string {
		body, err := st.StrategyCheckpoint(ctx, "account-risk", "strategy-leases-v1")
		if err != nil {
			t.Fatal(err)
		}
		var m map[string]any
		if err := json.Unmarshal(body, &m); err != nil {
			t.Fatal(err)
		}
		return slices.Sorted(maps.Keys(m))
	}
	day := int64(24 * 60 * 60 * 1000)
	for _, now := range []int64{100, day - 1} {
		if err := svc.CancelLeaseEntries(ctx, now); err != nil {
			t.Fatal(err)
		}
	}
	if got := bound(); !slices.Equal(got, []string{"a", "flat"}) {
		t.Fatalf("released early: %v", got)
	}
	if err := svc.CancelLeaseEntries(ctx, day+200); err != nil {
		t.Fatal(err)
	}
	if got := bound(); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("bound = %v", got)
	}
	// only the run that holds the binding removes it
	current := bindingOf(t, st, "a")
	for _, other := range []struct {
		path  string
		epoch int64
	}{{"", 0}, {current.Path, current.Epoch + 1}, {expired, current.Epoch}} {
		if err := svc.UnbindStrategyLeases(ctx, []ledger.StrategyID{"a"}, other.path, other.epoch); !errors.Is(err, account.ErrLeaseBound) {
			t.Fatalf("unbound by %+v: %v", other, err)
		}
	}
	if got := bound(); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("bound = %v", got)
	}
	if err := svc.UnbindStrategyLeases(ctx, []ledger.StrategyID{"a"}, current.Path, current.Epoch); err != nil {
		t.Fatal(err)
	}
	if got := bound(); len(got) != 0 {
		t.Fatalf("bound = %v", got)
	}
}

// bindingOf reads the stored lease binding of a strategy.
func bindingOf(t *testing.T, st *store.Store, strategy string) (b struct {
	Path  string
	Epoch int64
}) {
	t.Helper()
	body, err := st.StrategyCheckpoint(context.Background(), "account-risk", "strategy-leases-v1")
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]struct {
		Path  string `json:"path"`
		Epoch int64  `json:"epoch"`
	}
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatal(err)
	}
	b.Path, b.Epoch = m[strategy].Path, m[strategy].Epoch
	return b
}
