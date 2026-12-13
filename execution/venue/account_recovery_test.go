package venue

import (
	"context"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

func refreshBorrow(t *testing.T, adapter *fakeExecutionAdapter) (*account.SharedAccountBorrow, *store.Store) {
	t.Helper()
	store, registry, owner, _ := testStore(t)
	service := &account.SharedAccount{Ctx: context.Background(), Owner: owner, AccountStore: store, Executor: executorFor(store, owner, adapter), Opts: account.SharedExecutionOptions{Adapter: adapter, AuthoritativeSnapshot: true}}
	borrow := service.Borrow()
	t.Cleanup(func() { borrow.Release(); registry.Close() })
	return borrow, store
}

func TestRefreshWorkingOrdersRecoversMissedFill(t *testing.T) {
	adapter := &fakeExecutionAdapter{capabilities: ledger.AdapterCapabilities{QueryClientID: true, AuthoritativeNotFound: true}}
	adapter.query = func(context.Context, string, string) (ledger.QueryResult, error) {
		return ledger.QueryResult{Found: true, Authoritative: true, Complete: true, Receipt: ledger.SubmitReceipt{ExchangeID: "venue-order", Fills: []ledger.FillReport{{EventID: "fill-1", OrderID: "order", Steps: 10, Price: intentPrice("100"), Cost: intentPrice("1000"), Cumulative: true, AuthoritativeSnapshot: true, AtMS: 20}}}}, nil
	}
	borrow, store := refreshBorrow(t, adapter)
	planOrder(t, store, "order", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"strategy": 10})
	if err := executorFor(store, borrow.Service().Owner, adapter).Send("order", 10); err != nil {
		t.Fatal(err)
	}
	if err := borrow.RefreshWorkingOrders(context.Background(), 20); err != nil {
		t.Fatal(err)
	}
	order, err := store.Order(context.Background(), "order")
	if err != nil {
		t.Fatal(err)
	}
	if order.State != ledger.OrderFilled || order.FilledSteps != 10 {
		t.Fatalf("missed fill not recovered: %+v", order)
	}
	if calls := adapter.calls(); len(calls) != 2 || calls[0] != "Submit:"+order.ClientID || calls[1] != "Query:"+order.ClientID {
		t.Fatalf("unexpected calls: %v", calls)
	}
}

func TestRefreshWorkingOrdersCancelsExpiredOrder(t *testing.T) {
	adapter := &fakeExecutionAdapter{capabilities: ledger.AdapterCapabilities{QueryClientID: true, AuthoritativeNotFound: true}}
	queryCount := 0
	adapter.query = func(context.Context, string, string) (ledger.QueryResult, error) {
		queryCount++
		if queryCount == 1 {
			return ledger.QueryResult{Found: true, Authoritative: true, Complete: true, Receipt: ledger.SubmitReceipt{ExchangeID: "venue-order"}}, nil
		}
		return ledger.QueryResult{Found: true, Authoritative: true, Complete: true, Canceled: true, Receipt: ledger.SubmitReceipt{ExchangeID: "venue-order"}}, nil
	}
	borrow, store := refreshBorrow(t, adapter)
	planOrder(t, store, "order", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"strategy": 10})
	if err := executorFor(store, borrow.Service().Owner, adapter).Send("order", 10); err != nil {
		t.Fatal(err)
	}
	if err := borrow.RefreshWorkingOrders(context.Background(), 2000); err != nil {
		t.Fatal(err)
	}
	order, err := store.Order(context.Background(), "order")
	if err != nil {
		t.Fatal(err)
	}
	if order.State != ledger.OrderCanceled {
		t.Fatalf("expired order not canceled: %+v", order)
	}
	calls := adapter.calls()
	submits := 0
	for _, call := range calls {
		if len(call) >= 7 && call[:7] == "Submit:" {
			submits++
		}
	}
	if submits != 1 {
		t.Fatalf("refresh resubmitted order: %v", calls)
	}
	foundCancel := false
	for _, call := range calls {
		if call == "Cancel:venue-order" {
			foundCancel = true
		}
	}
	if !foundCancel {
		t.Fatalf("refresh did not cancel expired order: %v", calls)
	}
}
