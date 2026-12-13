package venue

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/lifecycle"
	hubpkg "github.com/banbox/banbot/execution/hub"
)


type lifecycleSnapshotAdapter struct {
	*fakeExecutionAdapter
	openOrders []ledger.QueryResult
}


func (a lifecycleSnapshotAdapter) Snapshot(context.Context) (ledger.VenueSnapshot, error) {
	return ledger.VenueSnapshot{Cash: "0", OpenOrders: a.openOrders}, nil
}


func TestLifecycleAccountStartup(t *testing.T) {
	for _, name := range []string{"no working orders", "confirmed open order", "recovery query failure"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			journal := lifecycle.Open(filepath.Join(t.TempDir(), "account.json"))
			if journal == nil {
				t.Fatal("could not open lifecycle journal")
			}
			defer journal.Finish(nil)

			queryErr := errors.New("venue query unavailable")
			open := ledger.QueryResult{
				Found: true, Authoritative: true, Complete: true,
				Receipt: ledger.SubmitReceipt{ExchangeID: "exchange-order"},
			}
			adapter := &fakeExecutionAdapter{capabilities: ledger.AdapterCapabilities{QueryClientID: true}}
			adapter.query = func(context.Context, string, string) (ledger.QueryResult, error) {
				if name == "recovery query failure" {
					return ledger.QueryResult{}, queryErr
				}
				return open, nil
			}
			borrow, store := refreshBorrow(t, adapter)
			venue := lifecycleSnapshotAdapter{fakeExecutionAdapter: adapter}
			if name != "no working orders" {
				planOrder(t, store, "order", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"strategy": 10})
				if err := executorFor(store, borrow.Service().Owner, adapter).Send("order", 10); err != nil {
					t.Fatal(err)
				}
				venue.openOrders = []ledger.QueryResult{open}
			}
			borrow.Service().Opts.Adapter = venue

			err := borrow.RecoverStartupOrders(ctx, journal)
			want := []string{"recovery:started"}
			if name == "recovery query failure" {
				if !errors.Is(err, queryErr) {
					t.Fatalf("recovery error = %v, want %v", err, queryErr)
				}
				want = append(want, "recovery:failed", "order_finality:unconfirmed")
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if err := borrow.ReconcileStartup("startup", 20, journal); err != nil {
					t.Fatal(err)
				}
				finality := "ok"
				if name == "confirmed open order" {
					finality = "unconfirmed"
				}
				want = append(want, "recovery:ok", "positions:started", "order_finality:"+finality, "positions:ok")
			}
			var got []string
			for _, event := range journal.Snapshot().Current.Events {
				if event.Kind == "recovery" || event.Kind == "positions" || event.Kind == "order_finality" {
					got = append(got, event.Kind+":"+event.Result)
				}
			}
			if !slices.Equal(got, want) {
				t.Fatalf("startup events = %v, want %v", got, want)
			}
		})
	}
}


func TestLifecycleHubRPCAccountScope(t *testing.T) {
	dir := t.TempDir()
	var closed atomic.Int32
	hub, err := hubpkg.NewHub(func(_ context.Context, request hubpkg.HubAccountRegistration) (hubpkg.HubAccountBinding, error) {
		journal := lifecycle.Open(filepath.Join(dir, request.Account.Account+".json"))
		if journal == nil {
			return hubpkg.HubAccountBinding{}, errors.New("could not open account lifecycle journal")
		}
		result := "ok"
		if request.Account.Account == "second" {
			result = "unconfirmed"
		}
		journal.Record("order_finality", result)
		binding := hubTestBinding(t, request.Account, &closed)
		binding.Lifecycle = journal
		shutdown := binding.Shutdown
		binding.Shutdown = func() error {
			journal.Finish(nil)
			return shutdown()
		}
		return binding, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hub.Close() })
	socket := hubTestSocket(t)
	server, err := hubpkg.ListenHubUnix(socket, hub)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	client := hubpkg.NewHubClient(socket)
	defer client.Close()

	ctx := context.Background()
	first := hubTestRegistration()
	second := first
	second.Account.Account = "second"
	for _, request := range []hubpkg.HubAccountRegistration{first, second} {
		if err := client.Register(ctx, request); err != nil {
			t.Fatal(err)
		}
	}
	for key, want := range map[ledger.AccountKey]string{first.Account: "ok", second.Account: "unconfirmed"} {
		got := client.LifecycleReader(key)(ctx)
		if got == nil || got.Current == nil || !slices.ContainsFunc(got.Current.Events, func(event lifecycle.Event) bool {
			return event.Kind == "order_finality" && event.Result == want
		}) {
			t.Fatalf("lifecycle for %+v = %+v, want order finality %q", key, got, want)
		}
	}
	unregistered := first.Account
	unregistered.SettlementDomain = "USD"
	if got := client.LifecycleReader(unregistered)(ctx); got != nil {
		t.Fatalf("unregistered account %+v received lifecycle %+v", unregistered, got)
	}
}
