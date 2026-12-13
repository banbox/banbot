package biz

import (
	"context"
	"testing"

	"github.com/banbox/banbot/rtenv"
)

func TestDashboardLedgerWithoutExecution(t *testing.T) {
	d := &RuntimeDeps{Env: &rtenv.Env{}}
	ledger := d.DashboardLedger(true)
	if ledger.Mode != "" || ledger.HasOwner() || d.ExecutionBacked() || d.RemoteLedger() || d.LedgerBridge() != nil {
		t.Fatalf("a local runtime has no execution ledger: %+v", ledger)
	}
	if _, bound, err := ledger.OwnerStatus(context.Background(), 0, 0); bound || err != nil {
		t.Fatalf("no owner status without an embedded account: %v %v", bound, err)
	}
	if bound, err := ledger.ResetOrderHalt(context.Background(), "x"); bound || err != nil {
		t.Fatalf("reset must report unbound: %v %v", bound, err)
	}
	if _, ok := ledger.OrderHalt(context.Background()); ok || ledger.Targets(context.Background()) != nil {
		t.Fatal("no halt or targets without a ledger")
	}
}
