package venue

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	hubpkg "github.com/banbox/banbot/execution/hub"
)


type hubLimitProvider struct {
	*PaperAdapter
	calls atomic.Int32
}


func (p *hubLimitProvider) DefaultLimitPrice(ctx context.Context, id string, side ledger.OrderSide, seconds int) (float64, error) {
	p.calls.Add(1)
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if id != "BTC" || side != ledger.Sell || seconds != 7 {
		return 0, errors.New("unexpected owner liquidity inputs")
	}
	return 123, nil
}


func TestHubDefaultLimitPriceUsesAdapterLiquidityProvider(t *testing.T) {
	request := hubTestRegistration()
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(request.Account)
	if err != nil {
		t.Fatal(err)
	}
	defer registry.Close()
	paper, err := NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	provider := &hubLimitProvider{PaperAdapter: paper}
	dir := t.TempDir()
	service, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{StorePath: filepath.Join(dir, "ledger.db"), SenderLeaseDir: filepath.Join(dir, "leases"), Adapter: provider, AuthoritativeSnapshot: true})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	hub, err := hubpkg.NewHub(func(context.Context, hubpkg.HubAccountRegistration) (hubpkg.HubAccountBinding, error) {
		return hubpkg.HubAccountBinding{Account: service, Shutdown: func() error { return nil }}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	if err := hub.Register(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	price, err := hub.DefaultLimitPrice(context.Background(), request.Account, "BTC", ledger.Sell, 7)
	if err != nil || price != 123 || provider.calls.Load() != 1 {
		t.Fatalf("owner algorithm not used: %v, %v, %d", price, err, provider.calls.Load())
	}
}


func TestHubDefaultLimitPriceRPCUsesOwnerQuoteAndRejectsStale(t *testing.T) {
	var closed atomic.Int32
	var stale atomic.Bool
	hub, err := hubpkg.NewHub(func(ctx context.Context, registration hubpkg.HubAccountRegistration) (hubpkg.HubAccountBinding, error) {
		binding := hubTestBinding(t, registration.Account, &closed)
		borrow := binding.Account.Borrow()
		defer borrow.Release()
		err := borrow.RegisterAccountQuotes([]ledger.Instrument{ledgerInstrument()}, func(ctx context.Context, _ string, now int64) (ledger.VisibleQuote, error) {
			if err := ctx.Err(); err != nil {
				return ledger.VisibleQuote{}, err
			}
			validUntil := now + 60000
			if stale.Load() {
				validUntil = now - 1
			}
			return ledger.VisibleQuote{Bid: intentPrice("99"), Ask: intentPrice("101"), AtMS: now, ReceivedMS: now, ValidUntilMS: validUntil}, nil
		}, func() int64 { return time.Now().UnixMilli() })
		return binding, err
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	server, err := hubpkg.ListenHubUnix(hubTestSocket(t), hub)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client := hubpkg.NewHubClient(server.Path)
	defer client.Close()
	registration := hubTestRegistration()
	if err := client.Register(context.Background(), registration); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		side ledger.OrderSide
		want float64
	}{{ledger.Buy, 101}, {ledger.Sell, 99}} {
		price, err := client.DefaultLimitPrice(context.Background(), registration.Account, ledgerInstrument().ID, tc.side, 3)
		if err != nil || price != tc.want {
			t.Fatalf("%s: price=%v err=%v", tc.side, price, err)
		}
	}
	for _, tc := range []struct {
		id      string
		side    ledger.OrderSide
		seconds int
	}{{"", ledger.Buy, 3}, {"missing", ledger.Buy, 3}, {ledgerInstrument().ID, "other", 3}, {ledgerInstrument().ID, ledger.Buy, -1}} {
		if price, err := client.DefaultLimitPrice(context.Background(), registration.Account, tc.id, tc.side, tc.seconds); err == nil || price != 0 {
			t.Fatalf("invalid request returned %v, %v", price, err)
		}
	}
	stale.Store(true)
	if price, err := client.DefaultLimitPrice(context.Background(), registration.Account, ledgerInstrument().ID, ledger.Buy, 3); err == nil || price != 0 {
		t.Fatalf("stale quote returned %v, %v", price, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.DefaultLimitPrice(ctx, registration.Account, ledgerInstrument().ID, ledger.Buy, 3); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
