package venue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
)


func TestReadOrderLifecycleUsesPersistedFacts(t *testing.T) {
	store, _, owner, path := testStore(t)
	ctx := context.Background()
	key := account.OrderLifecycleKey{Strategy: "a", Lot: "lot-a", OrderID: 21, StrategyName: "trend", Symbol: "BTC", TimeFrame: "1m"}
	metadata := storepkg.TimeSeriesMetadata{OrderID: key.OrderID, StrategyName: key.StrategyName, Symbol: key.Symbol, TimeFrame: key.TimeFrame}
	checkpoint, err := account.TimeSeriesMetadataCheckpoint(key.Strategy, key.Lot, metadata)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint.Events = []storepkg.StrategyAcceptedEvent{
		{Strategy: "a", Lot: "lot-a", Kind: ledger.EntryIntent, CommandID: "enter", AtMS: 10},
		{Strategy: "a", Lot: "different-lot", Kind: ledger.EntryIntent, CommandID: "unrelated", AtMS: 10},
	}
	if err := store.SaveAcceptedCheckpoint(ctx, checkpoint); err != nil {
		t.Fatal(err)
	}
	adapter := &fakeExecutionAdapter{}
	executor := executorFor(store, owner, adapter)
	planOrder(t, store, "other-lot", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"b": 10})
	if err := executor.Send("other-lot", 11); err != nil {
		t.Fatal(err)
	}
	planOrder(t, store, "entry", 2, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 10, "b": 10})
	if err := executor.Send("entry", 11); err != nil {
		t.Fatal(err)
	}
	applyFill := func(id, order string, steps, ms int64) {
		t.Helper()
		applied, err := store.ApplyFill(ctx, ledger.FillReport{EventID: id, OrderID: order, Steps: steps, Price: intentPrice("100"), AtMS: ms})
		if err != nil || !applied {
			t.Fatalf("apply %s: %v, %v", id, applied, err)
		}
	}
	applyFill("entry-part", "entry", 8, 12)
	applyFill("entry-rest", "entry", 12, 13)
	planOrder(t, store, "exit", 3, ledger.Sell, ledger.ExitIntent, map[string]int64{"a": 10})
	if err := executor.Send("exit", 14); err != nil {
		t.Fatal(err)
	}
	applyFill("exit-fill", "exit", 10, 15)
	planOrder(t, store, "cancel", 4, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 10})
	if err := executor.Send("cancel", 16); err != nil {
		t.Fatal(err)
	}
	adapter.query = func(_ context.Context, _, id string) (ledger.QueryResult, error) {
		return ledger.QueryResult{Found: true, Authoritative: true, Complete: true, Canceled: true, Receipt: ledger.SubmitReceipt{ExchangeID: id}}, nil
	}
	if err := executor.Cancel("cancel", 17); err != nil {
		t.Fatal(err)
	}

	result, err := account.ReadOrderLifecycle(ctx, path, store.Account(), key)
	if err != nil {
		t.Fatal(err)
	}
	wantStages := []string{"accepted", "submitted", "confirmed", "partialFill", "fill", "submitted", "confirmed", "fill", "submitted", "confirmed", "cancelRequested", "canceled"}
	if len(result.Events) != len(wantStages) || result.EntryFillMS != 12 || result.ExitFillMS != 15 {
		t.Fatalf("unexpected lifecycle: %+v", result)
	}
	for i, stage := range wantStages {
		event := result.Events[i]
		if event.Stage != stage || event.OrderID == "other-lot" {
			t.Fatalf("event %d = %+v, want %s", i, event, stage)
		}
		if stage == "confirmed" {
			body, err := json.Marshal(event)
			var fields map[string]json.RawMessage
			if err != nil || json.Unmarshal(body, &fields) != nil || string(fields["time"]) != "null" {
				t.Fatalf("confirmation must have time:null: %s (%v)", body, err)
			}
		}
	}
	submit, partial, exit := result.Events[1], result.Events[3], result.Events[7]
	if submit.Time == nil || *submit.Time != 11 || submit.Side != "enter" ||
		partial.Time == nil || *partial.Time != 12 || partial.Quantity != 0.4 ||
		len(partial.Prices) != 1 || partial.Prices[0] != 100 || exit.Side != "exit" || exit.Quantity != 1 {
		t.Fatalf("unexpected submit or fill facts: %+v %+v %+v", submit, partial, exit)
	}
	request, canceled := result.Events[10], result.Events[11]
	if request.Time == nil || *request.Time != 17 || request.Side != "enter" || canceled.Time != nil {
		t.Fatalf("unexpected cancellation facts: %+v %+v", request, canceled)
	}
	wrongAccount := store.Account()
	wrongAccount.Account += "-foreign"
	if _, err := account.ReadOrderLifecycle(ctx, path, wrongAccount, key); !errors.Is(err, account.ErrOrderLifecycleUnavailable) {
		t.Fatalf("foreign account: %v", err)
	}
	key.OrderID++
	if _, err := account.ReadOrderLifecycle(ctx, path, store.Account(), key); !errors.Is(err, account.ErrOrderLifecycleUnavailable) {
		t.Fatalf("foreign facade order ID: %v", err)
	}
}


func TestReadOrderLifecycleLimitsFactsAndNeverCreatesLedger(t *testing.T) {
	store, _, _, path := testStore(t)
	ctx := context.Background()
	key := account.OrderLifecycleKey{Strategy: "a", Lot: "lot-a", OrderID: 21, StrategyName: "trend", Symbol: "BTC", TimeFrame: "1m"}
	metadata := storepkg.TimeSeriesMetadata{OrderID: key.OrderID, StrategyName: key.StrategyName, Symbol: key.Symbol, TimeFrame: key.TimeFrame}
	checkpoint, err := account.TimeSeriesMetadataCheckpoint(key.Strategy, key.Lot, metadata)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= account.OrderLifecycleLimit; i++ {
		checkpoint.Events = append(checkpoint.Events, storepkg.StrategyAcceptedEvent{
			Strategy: key.Strategy, Lot: key.Lot, Kind: ledger.EntryIntent, CommandID: fmt.Sprintf("cmd-%d", i), AtMS: int64(i),
		})
	}
	if err := store.SaveAcceptedCheckpoint(ctx, checkpoint); err != nil {
		t.Fatal(err)
	}
	result, err := account.ReadOrderLifecycle(ctx, path, store.Account(), key)
	if !errors.Is(err, account.ErrOrderLifecycleLimit) || len(result.Events) != 0 {
		t.Fatalf("expected no partial response on limit: %+v, %v", result, err)
	}
	missing := filepath.Join(t.TempDir(), "missing.db")
	if _, err := account.ReadOrderLifecycle(ctx, missing, store.Account(), key); err == nil {
		t.Fatal("missing ledger was readable")
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("reader created a ledger: %v", err)
	}
}
