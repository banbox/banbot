package venue

import (
	"context"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
)

func TestFramedExecutionIDsSeparateValidSlashTuplesAndTypes(t *testing.T) {
	if storepkg.LegacyRebalanceID("a/b", "/", "c") == storepkg.LegacyRebalanceID("a", "/", "b/c") {
		if ledger.RebalanceID("a/b", "/", "c") == ledger.RebalanceID("a", "/", "b/c") {
			t.Fatal("slash tuples collide")
		}
	} else {
		t.Fatal("fixture does not reproduce old collision")
	}
	if ledger.RebalanceID(int64(1)) == ledger.RebalanceID("1") || ledger.RebalanceID("ab", "c") == ledger.RebalanceID("a", "bc") {
		t.Fatal("typed component boundaries collide")
	}
}

func TestAcceptedLegacyRetryAndNewCollisionRemainDistinct(t *testing.T) {
	for _, backend := range []string{"SQLite", "MemoryStore"} {
		t.Run(backend, func(t *testing.T) {
			store, _, _, _ := testStore(t)
			ctx := context.Background()
			old := storepkg.StrategyAcceptedEvent{Strategy: "a/b", Lot: "c", Kind: ledger.EntryIntent, CommandID: "command", AtMS: 10}
			other := old
			other.Strategy, other.Lot = "a", "b/c"
			body, _ := ledger.Payload(old)
			oldID := "accepted-" + storepkg.LegacyRebalanceID(old.Strategy, "/", old.Lot, "/", old.Kind, "/", old.CommandID)
			if err := store.Commit(ctx, func(tx *storepkg.StoreTxn) error {
				if _, err := store.RecordEvent(tx, oldID, "StrategyAccepted", body); err != nil {
					return err
				}
				return store.CommitAccountEvent(tx, oldID, dnum.Zero, nil)
			}); err != nil {
				t.Fatal(err)
			}
			checkpoint := storepkg.StrategyCheckpoint{Strategy: "ts", Name: "acceptance", Payload: []byte(`{}`), Events: []storepkg.StrategyAcceptedEvent{old, other}}
			for range 2 {
				if err := store.SaveAcceptedCheckpoint(ctx, checkpoint); err != nil {
					t.Fatal(err)
				}
			}
			events, err := store.EventsAfter(ctx, 0, 10)
			if err != nil || len(events) != 2 || events[0].ID != oldID || events[0].ID == events[1].ID {
				t.Fatal("legacy retry duplicated or distinct command collided", events, err)
			}
			changed := old
			changed.AtMS++
			checkpoint.Events = []storepkg.StrategyAcceptedEvent{changed}
			if err := store.SaveAcceptedCheckpoint(ctx, checkpoint); err == nil {
				t.Fatal("legacy command identity accepted changed timestamp")
			}
		})
	}
}

func TestReopenPreservesOldAttemptDedupAndStableClientID(t *testing.T) {
	store, _, owner, path := testStore(t)
	ctx := context.Background()
	order := planOrder(t, store, "old/attempt", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 10})
	stored, err := store.Order(ctx, order.ID)
	if err != nil {
		t.Fatal(err)
	}
	started := ledger.OrderAttempt{OrderID: order.ID, Number: 1, Kind: ledger.SubmitAttempt, Generation: owner.Token().Generation, AtMS: 11, Phase: ledger.AttemptStarted, Result: "Sending"}
	if err := store.Commit(ctx, func(tx *storepkg.StoreTxn) error {
		if err := tx.Repo.SetOrderAttempt(order.ID, 1, "1"); err != nil {
			return err
		}
		if err := store.SetOrderState(tx, order.ID, ledger.OrderUnknown); err != nil {
			return err
		}
		for _, phase := range []ledger.AttemptPhase{ledger.AttemptStarted, ledger.AttemptResult} {
			attempt := started
			attempt.Phase = phase
			if phase == ledger.AttemptResult {
				attempt.Result = "Acknowledged"
			}
			body, _ := ledger.Payload(attempt)
			id := store.LegacyAttemptIdentity(order.ID, 1, phase)
			if phase == ledger.AttemptResult {
				id += "-" + storepkg.LegacyRebalanceID(body)
			}
			if _, err := store.RecordEvent(tx, id, "OrderAttempt", body); err != nil {
				return err
			}
			if err := store.CommitAccountEvent(tx, id, dnum.Zero, nil); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	store.Close()
	reopened, err := storepkg.OpenStore(path, store.Key)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	adapter := &fakeExecutionAdapter{capabilities: ledger.AdapterCapabilities{QueryClientID: true}}
	adapter.query = func(_ context.Context, clientID, _ string) (ledger.QueryResult, error) {
		if clientID != stored.ClientID {
			t.Fatal("retry changed persisted client ID", clientID, stored.ClientID)
		}
		return ledger.QueryResult{Found: true, Authoritative: true, Complete: true, Receipt: ledger.SubmitReceipt{ExchangeID: "ack"}}, nil
	}
	if err := executorFor(reopened, owner, adapter).Recover(order.ID); err != nil {
		t.Fatal(err)
	}
	attempts, err := reopened.OrderAttempts(ctx, order.ID)
	if err != nil || len(attempts) != 2 {
		t.Fatal("old result replay added duplicate audit", attempts, err)
	}
	current, err := reopened.Order(ctx, order.ID)
	if err != nil || current.ClientID != stored.ClientID || current.State != ledger.OrderAcknowledged {
		t.Fatal("reopen changed existing identity", current, err)
	}
	if len(adapter.calls()) != 1 {
		t.Fatal("recovery resubmitted old uncertain order", adapter.calls())
	}
}
