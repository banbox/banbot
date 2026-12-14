package runtime

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/biz/trader"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

// readerClock is the TTL clock of a HubAccountReader under test: it only moves when the test advances it, so
// whether a read is served from the cache never depends on how fast the machine runs.
type readerClock struct{ ns atomic.Int64 }

func freezeReaderClock(r *orders.HubAccountReader) *readerClock {
	c := &readerClock{}
	c.ns.Store(time.Now().UnixNano())
	r.SetClock(func() time.Time { return time.Unix(0, c.ns.Load()) })
	return c
}

// hubTTLStep is more than the reader's one-second TTL.
const hubTTLStep = 1100 * time.Millisecond

func (c *readerClock) advance(d time.Duration) { c.ns.Add(int64(d)) }

func tsMetricsJob(rt *Runtime) *strat.StratJob {
	job := &strat.StratJob{Account: "default", Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "ts-metrics",
		},
	}}
	engine.Of(job).BindRuntimeState(rt.Strategies, rt.Core, rt.Clock)
	return job
}

// awaitFillsApplied waits until the manager's poll has folded every committed event of the account (its ledger
// cursor reached the Hub's checkpoint): from then on only a new command or fill can move the cache's stamp.
func (f *hubTSFixture) awaitFillsApplied(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		snap, err := f.client.Snapshot(context.Background(), f.owner.key)
		if err != nil {
			t.Fatal(err)
		}
		if stamp, idle := f.manager.OrderStamp(); idle && stamp[1] >= snap.Checkpoint {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("manager never applied the committed events up to checkpoint %d", snap.Checkpoint)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Time-series Hub robots read account metrics through the cached reader.
func TestHubTSAccountMetricsCachedAndMatchFreshRead(t *testing.T) {
	f := newHubTSFixture(t, nil)
	if od, e := f.manager.EnterOrder(&orm.Instrument{ID: 1, Symbol: "BTC"}, "ws", &strat.EnterReq{CommandID: "open", Tag: "x"}); e != nil || od == nil {
		t.Fatal(od, e)
	}
	deps := f.rt.BizDeps()
	reader := orders.BoundHubAccountReader(deps)
	if reader == nil || reader != orders.BoundHubAccountReader(deps) {
		t.Fatal("time-series Hub runtime has no stable cached reader")
	}
	clock := freezeReaderClock(reader)
	job := tsMetricsJob(f.rt)
	// The manager's background poll applies the fill by moving the ledger cursor, which legitimately expires the
	// cache once per committed event: wait for that end state, not for a quiet stretch of reads.
	f.awaitFillsApplied(t)
	job.Wallet().Equity()
	eq, av := job.Wallet().Equity(), job.Wallet().Available()
	if eq <= 0 || av >= eq {
		t.Fatalf("open position not reflected: equity=%v available=%v", eq, av)
	}
	// Same value an uncached Hub query produces.
	_, m, backed, remote := trader.ExecutionAccountBalance(deps, "default")
	if !backed || !remote || !m.Valid || m.Equity != eq || m.Available != av {
		t.Fatalf("cached read %+v differs from strategy view %v/%v", m, eq, av)
	}
	base := reader.RPCRounds()
	for i := 0; i < 200; i++ {
		job.Wallet().Equity()
		trader.ExecutionAccountBalance(deps, "default")
	}
	if n := reader.RPCRounds(); n != base {
		t.Fatalf("rounds under repeated reads = %d, want %d", n, base)
	}
	// A command of this robot expires the cache before the TTL.
	if od, e := f.manager.EnterOrder(&orm.Instrument{ID: 1, Symbol: "BTC"}, "ws", &strat.EnterReq{CommandID: "open2", Tag: "y"}); e != nil || od == nil {
		t.Fatal(od, e)
	}
	job.Wallet().Equity()
	if n := reader.RPCRounds(); n <= base {
		t.Fatalf("rounds after own order = %d, want > %d", n, base)
	}
	f.awaitFillsApplied(t)
	job.Wallet().Equity()
	// After the TTL a new round happens even though nothing else changed.
	base = reader.RPCRounds()
	clock.advance(hubTTLStep)
	job.Wallet().Equity()
	if n := reader.RPCRounds(); n != base+1 {
		t.Fatalf("rounds after TTL = %d, want %d", n, base+1)
	}
}

// The manager's poll holds its mutex while it saves the journal (an fsync on every tick). A read that finds the
// manager locked for that reason is not a read taken during a command: it is served from the cache, and the cached
// read allocates nothing.
func TestHubTSAccountReaderIgnoresPollLockAndDoesNotAllocate(t *testing.T) {
	f := newHubTSFixture(t, nil)
	if od, e := f.manager.EnterOrder(&orm.Instrument{ID: 1, Symbol: "BTC"}, "ws", &strat.EnterReq{CommandID: "open", Tag: "x"}); e != nil || od == nil {
		t.Fatal(od, e)
	}
	deps := f.rt.BizDeps()
	reader := orders.BoundHubAccountReader(deps)
	freezeReaderClock(reader)
	// The fill is applied by the polling worker: wait for that end state (the ledger cursor reached the
	// checkpoint of the fill), then prime the cache.
	var m strat.AccountMetrics
	for deadline := time.Now().Add(10 * time.Second); ; {
		if m = reader.Read(deps); m.Valid && m.Equity > m.Available {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("open position never reflected: %+v", m)
		}
		time.Sleep(10 * time.Millisecond)
	}
	f.awaitFillsApplied(t)
	reader.Read(deps)
	base := reader.RPCRounds()
	f.manager.Mu.Lock() // what the poll does while it saves the journal
	for i := 0; i < 50; i++ {
		reader.Read(deps)
	}
	allocs := testing.AllocsPerRun(100, func() { reader.Read(deps) })
	f.manager.Mu.Unlock()
	if n := reader.RPCRounds(); n != base {
		t.Fatalf("rounds while the manager mutex was held by a poll = %d, want %d", n, base)
	}
	if allocs != 0 {
		t.Fatalf("cached read allocates %v times", allocs)
	}
}

// A Hub that accepts connections but never answers must not block a read.
func TestHubTSAccountMetricsHungHubBounded(t *testing.T) {
	f := newHubTSFixture(t, nil)
	dir, err := os.MkdirTemp("", "hub-hung-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	var conns []net.Conn
	done := make(chan struct{})
	go func() {
		for {
			c, e := ln.Accept()
			if e != nil {
				close(done)
				return
			}
			conns = append(conns, c) // never read, never answer
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		<-done
		for _, c := range conns {
			c.Close()
		}
	})
	hung := hub.NewHubClient(sock)
	t.Cleanup(func() { hung.Close() })
	bridge := &biz.HubOrderBridgeConfig{Client: hung, Account: f.owner.key, Bridge: *f.owner.bridge, WriterID: "hung", StatePath: filepath.Join(dir, "r.json"), SyncSend: true}
	rt2, err := f.owner.process.NewRuntime(Options{Mode: core.RunModeLive, Env: core.RunEnvDryRun, HubOrderBridge: bridge})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { rt2.Close(); rt2.Join() }()
	deps := rt2.BizDeps()
	start := time.Now()
	_, m, _, _ := trader.ExecutionAccountBalance(deps, "default")
	if el := time.Since(start); el > 5*time.Second {
		t.Fatalf("hung Hub blocked the read for %v", el)
	}
	if m.Valid {
		t.Fatalf("hung Hub produced valid metrics: %+v", m)
	}
	// The failure is cached for the TTL: no second 3s wait.
	start = time.Now()
	trader.ExecutionAccountBalance(deps, "default")
	if el := time.Since(start); el > 500*time.Millisecond {
		t.Fatalf("failed read was not cached: %v", el)
	}
	if n := orders.BoundHubAccountReader(deps).RPCRounds(); n != 1 {
		t.Fatalf("rounds = %d, want 1", n)
	}
}
