package venue

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)


// rejectedByAbsence leaves an order Rejected by authoritative absence and returns its executor and stored row.
func rejectedByAbsence(t *testing.T, s *store.Store, owner *account.AccountHandle, id string) (*account.OwnerExecutor, ledger.StoredOrder) {
	t.Helper()
	order := planOrder(t, s, id, 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 10})
	adapter := &fakeExecutionAdapter{capabilities: ledger.AdapterCapabilities{QueryClientID: true, AuthoritativeNotFound: true}}
	adapter.submit = func(context.Context, ledger.OrderIntent, string) (ledger.SubmitReceipt, error) {
		return ledger.SubmitReceipt{}, errors.New("acknowledgement lost")
	}
	e := executorFor(s, owner, adapter)
	if err := e.Send(order.ID, 11); err == nil {
		t.Fatal("submission uncertainty hidden")
	}
	adapter.query = func(context.Context, string, string) (ledger.QueryResult, error) {
		return ledger.QueryResult{Authoritative: true}, nil
	}
	if err := e.Recover(order.ID); err != nil {
		t.Fatal(err)
	}
	stored, err := s.Order(context.Background(), order.ID)
	if err != nil || stored.State != ledger.OrderRejected {
		t.Fatal("authoritative absence did not reject the order", stored.State, err)
	}
	return e, stored
}


func TestReopenRejectedOrderAllowsTheLateFill(t *testing.T) {
	for _, backend := range []string{"SQLite", "MemoryStore", "MemoryHistory"} {
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			s, _, owner, _ := testStore(t)
			e, rejected := rejectedByAbsence(t, s, owner, "reopened")
			report := ledger.FillReport{EventID: "late-fill", OrderID: rejected.Intent.ID, Steps: 2, Price: intentPrice("100"), Fee: intentPrice("0.02"), AtMS: 12}
			if err := e.ApplyTrade(report); err == nil || !strings.Contains(err.Error(), "unsent/rejected") {
				t.Fatal("the late fill must be refused before the reopen", err)
			}
			cmd := store.OrderReopen{ID: "reopen-1", OrderID: rejected.Intent.ID, ClientID: rejected.ClientID, By: "operator", Reason: "venue shows the order existed", Evidence: "trade 77", AtMS: 20}
			bad := cmd
			bad.ID, bad.Evidence = "reopen-bad", ""
			if _, err := e.ReopenRejectedOrder(bad); err == nil {
				t.Fatal("a reopen without evidence was accepted")
			}
			bad = cmd
			bad.ID, bad.ClientID = "reopen-other", "other-client"
			if _, err := e.ReopenRejectedOrder(bad); err == nil {
				t.Fatal("a reopen of a different identity was accepted")
			}
			if stored, _ := s.Order(ctx, rejected.Intent.ID); stored.State != ledger.OrderRejected {
				t.Fatal("a refused reopen changed the order", stored.State)
			}
			reopened, err := e.ReopenRejectedOrder(cmd)
			if err != nil || !reopened {
				t.Fatal(reopened, err)
			}
			if again, err := e.ReopenRejectedOrder(cmd); err != nil || again {
				t.Fatal("a replayed command must be a no-op", again, err)
			}
			changed := cmd
			changed.Reason = "something else"
			if _, err := e.ReopenRejectedOrder(changed); !errors.Is(err, ledger.ErrEventReused) {
				t.Fatal("a reused command identity with other content must fail", err)
			}
			stored, err := s.Order(ctx, rejected.Intent.ID)
			if err != nil || stored.State != ledger.OrderUnknown || stored.FilledSteps != 0 {
				t.Fatal("reopen must leave an unfilled Unknown order", stored, err)
			}
			// the event log carries the decision and what it overrode
			kind, body, err := eventOf(t, s, cmd.ID)
			if err != nil || kind != store.OrderReopenEventKind || !strings.Contains(body, `"PreviousState":"Rejected"`) || !strings.Contains(body, "trade 77") {
				t.Fatal("reopen audit record missing", kind, body, err)
			}
			if err := e.ApplyTrade(report); err != nil {
				t.Fatal("late fill refused after the reopen:", err)
			}
			filled, err := s.Order(ctx, rejected.Intent.ID)
			if err != nil || filled.FilledSteps != 2 || filled.State != ledger.OrderUnknown {
				t.Fatal("late fill not booked on the reopened order", filled, err)
			}
			snap, err := s.Snapshot(ctx)
			if err != nil || len(snap.Lots) == 0 {
				t.Fatal("late fill created no lot", snap, err)
			}
			if _, err := e.ReopenRejectedOrder(store.OrderReopen{ID: "reopen-2", OrderID: rejected.Intent.ID, ClientID: rejected.ClientID, By: "op", Reason: "again", Evidence: "x"}); err == nil {
				t.Fatal("an order that is no longer rejected was reopened")
			}
		})
	}
}


func eventOf(t *testing.T, s *store.Store, id string) (kind, body string, err error) {
	t.Helper()
	err = s.Commit(context.Background(), func(tx *store.StoreTxn) error {
		kind, body, err = tx.Repo.Event(id)
		return err
	})
	return
}


// A refused reopen of an order that is not Rejected leaves no audit record.
func TestReopenRefusesAnOrderThatIsNotRejected(t *testing.T) {
	s, _, owner, _ := testStore(t)
	order := planOrder(t, s, "live-order", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 10})
	e := executorFor(s, owner, &fakeExecutionAdapter{})
	stored, err := s.Order(context.Background(), order.ID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.ReopenRejectedOrder(store.OrderReopen{ID: "reopen-live", OrderID: order.ID, ClientID: stored.ClientID, By: "op", Reason: "r", Evidence: "e"})
	if !errors.Is(err, ledger.ErrIllegalTransition) {
		t.Fatal("a prepared order was reopened", err)
	}
	if _, _, err := eventOf(t, s, "reopen-live"); err == nil {
		t.Fatal("a refused reopen left an audit record")
	}
}
