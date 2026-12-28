package orders

import (
	"context"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/rtenv"
)

// stopBookPort is a Hub that answers as a client does: a request under a cancelled context is not made.
type stopBookPort struct{ exacct.HubPort }

func (stopBookPort) PendingOrders(ctx context.Context, _ ledger.AccountKey) ([]ledger.PendingDefinition, error) {
	return nil, ctx.Err()
}

// The "bot is stopping" notice reads the stops the positions hold while the run is already shutting down.
func TestProtectedStopsAreReadWhileTheRunStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	state, err := core.NewState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	m := &TSOrderMgr{Ctx: ctx, Deps: &biz.RuntimeDeps{Env: &rtenv.Env{Core: state}}}
	m.Config.Client = stopBookPort{}
	if _, err := m.ProtectedStops(); err != nil {
		t.Fatalf("stops of a stopping run: %v", err)
	}
}
