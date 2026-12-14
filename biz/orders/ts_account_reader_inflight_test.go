package orders

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/rtenv"
)

// cashHub is a Hub whose account holds a cash balance the test moves; every Snapshot is one RPC round.
type cashHub struct {
	exacct.HubPort
	cash atomic.Int64
}

func (h *cashHub) Snapshot(context.Context, ledger.AccountKey) (ledger.AccountSnapshot, error) {
	return ledger.AccountSnapshot{AccountSettledCash: dnum.NewFromInt(h.cash.Load()), UnassignedCash: dnum.NewFromInt(h.cash.Load())}, nil
}

// A read taken while a command is being sent must not be cached: the Hub may or may not have applied the command,
// so the next read, once the send is over, has to ask again and show the state after it.
func TestHubAccountReaderDoesNotCacheAReadDuringASend(t *testing.T) {
	deps := &biz.RuntimeDeps{Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeLive))}}
	hub := &cashHub{}
	hub.cash.Store(100)
	var sending atomic.Bool
	var serial atomic.Int64
	reader := &HubAccountReader{client: hub, bridge: &biz.SharedOrderBridgeConfig{},
		stamp: func() ([2]int64, bool) { return [2]int64{serial.Load(), 0}, !sending.Load() }}
	now := time.Now()
	reader.SetClock(func() time.Time { return now })
	if deps.Core.Context() == nil {
		t.Skip("the runtime state has no context to bound the request")
	}

	// idle: the first read fetches, the second is served from the cache
	first := reader.Read(deps)
	if !first.Valid || first.Equity != 100 || reader.RPCRounds() != 1 {
		t.Fatalf("first read = %+v after %d rounds", first, reader.RPCRounds())
	}
	reader.Read(deps)
	if reader.RPCRounds() != 1 {
		t.Fatalf("an idle repeat read must be cached, rounds = %d", reader.RPCRounds())
	}

	// a command is on its way to the Hub: the read sees the Hub as it is, but is not kept
	sending.Store(true)
	serial.Add(1)
	hub.cash.Store(100) // the Hub has not applied the command yet
	during := reader.Read(deps)
	if during.Equity != 100 || reader.RPCRounds() != 2 {
		t.Fatalf("read during the send = %+v after %d rounds", during, reader.RPCRounds())
	}
	reader.Read(deps)
	if reader.RPCRounds() != 3 {
		t.Fatalf("reads during a send must never be served from the cache, rounds = %d", reader.RPCRounds())
	}

	// the send finishes and the Hub applied it: the very next read shows the post-send state, within the TTL
	hub.cash.Store(70)
	sending.Store(false)
	after := reader.Read(deps)
	if after.Equity != 70 || reader.RPCRounds() != 4 {
		t.Fatalf("read after the send = %+v after %d rounds, want equity 70 from a fresh round", after, reader.RPCRounds())
	}
	reader.Read(deps)
	if reader.RPCRounds() != 4 {
		t.Fatalf("the settled read must be cached again, rounds = %d", reader.RPCRounds())
	}
}
