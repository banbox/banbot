package hub

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	accountpkg "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/internal/botstatus"
)

func hubUnavailable() *botstatus.Condition {
	for _, c := range botstatus.Conditions() {
		if c.Code == botstatus.HubUnavailable && c.ResolvedMS == 0 {
			return &c
		}
	}
	return nil
}

func waitFor(t *testing.T, within time.Duration, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(within); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
	}
}

func keepTestFactory(built *atomic.Int64) HubAccountFactory {
	return func(context.Context, HubAccountRegistration) (HubAccountBinding, error) {
		registry := &accountpkg.AccountRegistry{}
		owner, err := registry.Acquire(keepTestAccount)
		if err != nil {
			return HubAccountBinding{}, err
		}
		paper, err := venue.NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
		if err != nil {
			return HubAccountBinding{}, err
		}
		service, err := accountpkg.NewSharedAccount(owner, accountpkg.SharedExecutionOptions{Memory: true, Adapter: paper, AuthoritativeSnapshot: true})
		if err != nil {
			return HubAccountBinding{}, err
		}
		built.Add(1)
		return HubAccountBinding{Account: service, Shutdown: func() error { registry.Close(); return service.Close() }}, nil
	}
}

var keepTestAccount = ledger.AccountKey{VenueSessionIdentity: "keep", Account: "acc", SettlementDomain: "USDT"}

// A Hub restarted on the same socket holds no account. The kept client learns it from its own probe or from a failing
// call, registers again once however many calls fail at the same time, and reports one condition for as long as it
// is lost.
func TestKeptClientRegistersAgainAfterAHubRestart(t *testing.T) {
	interval, grace := HubKeepInterval, HubKeepGrace
	HubKeepInterval, HubKeepGrace = 20*time.Millisecond, 100*time.Millisecond
	t.Cleanup(func() { HubKeepInterval, HubKeepGrace = interval, grace })
	dir, err := os.MkdirTemp("", "hubk-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "h.sock")
	var accounts atomic.Int64
	// every registration of the test Hub builds a real account owner over a fresh store
	start := func() *HubServer {
		h, err := NewHub(keepTestFactory(&accounts))
		if err != nil {
			t.Fatal(err)
		}
		server, err := ListenHubUnix(socket, h)
		if err != nil {
			t.Fatal(err)
		}
		return server
	}
	server := start()
	client := NewHubClient(socket)
	t.Cleanup(client.Close)
	request := HubAccountRegistration{Account: keepTestAccount, Env: "dry_run", Configuration: json.RawMessage(`{}`)}
	ctx := context.Background()
	if err := client.Register(ctx, request); err != nil {
		t.Fatal(err)
	}
	var registrations atomic.Int64
	client.Keep(ctx, request.Account, func(ctx context.Context) error {
		registrations.Add(1)
		return client.Register(ctx, request)
	})
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = client.Snapshot(ctx, request.Account)
	if !errors.Is(err, ErrHubRequestFailed) || !errors.Is(err, accountpkg.ErrHubUnavailable) {
		t.Fatalf("a call to a stopped Hub: %v", err)
	}
	if !client.Lost() {
		t.Fatal("the client does not say its Hub is lost")
	}
	var first *botstatus.Condition
	waitFor(t, 5*time.Second, "a stopped Hub is not reported", func() bool { first = hubUnavailable(); return first != nil })
	time.Sleep(300 * time.Millisecond)
	if again := hubUnavailable(); again == nil || again.SinceMS != first.SinceMS {
		t.Fatalf("not one condition: %+v then %+v", first, again)
	}
	server = start()
	t.Cleanup(func() { _ = server.Close() })
	var calls sync.WaitGroup
	for range 8 {
		calls.Add(1)
		go func() {
			defer calls.Done()
			_, _ = client.Snapshot(ctx, request.Account)
		}()
	}
	calls.Wait()
	waitFor(t, 30*time.Second, "the account was not registered again", func() bool {
		_, err := client.Snapshot(ctx, request.Account)
		return err == nil && hubUnavailable() == nil && !client.Lost()
	})
	if got := accounts.Load(); got != 2 {
		t.Fatalf("%d account owners built, want one per Hub", got)
	}
	settled := registrations.Load()
	time.Sleep(300 * time.Millisecond)
	if got := registrations.Load(); got != settled {
		t.Fatalf("registered %d more times while the Hub holds the account", got-settled)
	}
}

// A Hub that is up but never answers a command in time saw it: the failure is not marked as "did nothing", so an edit
// that always times out uses up its attempts instead of being offered for ever.
func TestKeptClientDoesNotCallALateAnswerUnavailable(t *testing.T) {
	dir, err := os.MkdirTemp("", "hubt-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "h.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release })}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { close(release); _ = server.Close() })
	client := NewHubClient(socket)
	t.Cleanup(client.Close)
	client.Client.Timeout = 200 * time.Millisecond
	client.Keep(context.Background(), keepTestAccount, func(context.Context) error { return errors.New("not used") })
	_, err = client.Snapshot(context.Background(), keepTestAccount)
	if !errors.Is(err, ErrHubRequestFailed) || errors.Is(err, accountpkg.ErrHubUnavailable) {
		t.Fatalf("a late answer: %v", err)
	}
}
