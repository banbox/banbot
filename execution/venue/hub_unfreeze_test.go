package venue

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	hubpkg "github.com/banbox/banbot/execution/hub"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// A Hub robot learns why the account stays frozen; the route's generic failure text would not tell it.
func TestHubUnfreezeRiskReportsWhyItIsRefused(t *testing.T) {
	ctx := context.Background()
	b, _ := strategyService(t, true)
	hub, err := hubpkg.NewHub(func(context.Context, hubpkg.HubAccountRegistration) (hubpkg.HubAccountBinding, error) {
		return hubpkg.HubAccountBinding{Account: b.Service(), Shutdown: func() error { return nil }}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	path := hubTestSocket(t)
	server, err := hubpkg.ListenHubUnix(path, hub)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	client := hubpkg.NewHubClient(path)
	t.Cleanup(client.Close)
	key := b.Service().AccountKey()
	if err := client.Register(ctx, hubpkg.HubAccountRegistration{Account: key, Env: "dry_run", Configuration: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	// money that left the venue account: the ledger no longer agrees with it
	gone := dnum.NewFromInt(-5)
	if _, err := b.Service().Store().ApplyCashEvent(ctx, ledger.CashEvent{ID: "withdrawal", Kind: ledger.ExternalCashChange,
		AccountDelta: gone, Postings: []ledger.CashPosting{{Amount: gone}}, AtMS: 1}); err != nil {
		t.Fatal(err)
	}
	if err := client.UnfreezeRisk(ctx, key, "admin"); err == nil || !strings.Contains(err.Error(), "cash mismatch") {
		t.Fatalf("refusal = %v", err)
	}
	snapshot, err := client.Snapshot(ctx, key)
	if err != nil || !snapshot.RiskFrozen {
		t.Fatal("a refused unfreeze lifted the freeze", err)
	}
}
