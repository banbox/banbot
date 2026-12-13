package trader

import (
	"testing"

	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

// rollRawStore is the stored raw bar history of the OLD contract (what its own feeder would read): the order
// manager reads it to match the close of the old leg at the roll bar.
type rollRawStore struct {
	env  *scnEnv
	rows map[int32]map[int64]*orm.DataSeries
	read int
}

func newRollRawStore(env *scnEnv) *rollRawStore {
	s := &rollRawStore{env: env, rows: map[int32]map[int64]*orm.DataSeries{}}
	env.mgr.Rolls.Reader = func(ins *orm.Instrument, _ string, startMS, _ int64) (*orm.DataSeries, *errs.Error) {
		s.read++
		return s.rows[ins.ID][startMS], nil
	}
	return s
}

func (s *rollRawStore) add(ins *orm.Instrument, bars ...scnBar) {
	for _, b := range bars {
		row := s.env.rawRow(ins, b)
		if s.rows[ins.ID] == nil {
			s.rows[ins.ID] = map[int64]*orm.DataSeries{}
		}
		s.rows[ins.ID][row.TimeMS] = row
	}
}

func rollRetries(env *scnEnv, n int) {
	cfg := env.deps.Strategies.ConfigView()
	cfg.Markets["sim"].Roll = &config.RollConfig{CloseRetryBars: n}
}

// held is the long quantity on each contract.
func rollHeld(env *scnEnv, inss []*orm.Instrument) (a, b float64) {
	ea, eb := env.Ledger().Exposure(inss[1].ID), env.Ledger().Exposure(inss[2].ID)
	return ea.LongToday + ea.LongYesterday, eb.LongToday + eb.LongYesterday
}

// The old leg closes through normal matching on the old contract's raw bar of the roll bar (its open, 5002), and
// the new leg fills at the open of the same roll bar on the new contract (5100): zero flat bars and zero overlap
// bars between the legs.
func TestScenarioRollOldLegAtRawBarAndNewLegSameBar(t *testing.T) {
	env, feed, inss, od := rollSetup(t, "auto")
	store := newRollRawStore(env)
	store.add(inss[1], scnBar{At: "2024-03-06 21:00", O: 5002, H: 5010, L: 4995, C: 5005})
	a, b := rollHeld(env, inss)
	scnExact(t, "ag2404 before the roll", a, 2)
	scnExact(t, "ag2405 before the roll", b, 0)
	feed.feed(scnBar{At: "2024-03-06 21:00", O: 5100, H: 5110, L: 5090, C: 5105})
	if od.Status != ormo.InOutStatusFullExit || od.ExitTag != core.ExitTagRoll {
		t.Fatalf("old leg: status=%d tag=%q", od.Status, od.ExitTag)
	}
	rollMS := env.ms("2024-03-06 21:00")
	scnExact(t, "old leg exit price (raw ag2404 open at the roll bar)", od.Exit.Average, 5002)
	// the fill time is the bar open plus the simulated network latency, not a later bar
	if od.ExitAt < rollMS || od.ExitAt >= rollMS+60_000 {
		t.Errorf("old leg exit time %d want the roll bar open %d (+latency)", od.ExitAt, rollMS)
	}
	nw := env.oneOpen()
	if nw.Symbol != "ag2405" || nw.Enter.Filled != 2 {
		t.Fatalf("new leg: %s filled=%v", nw.Symbol, nw.Enter.Filled)
	}
	scnExact(t, "new leg price (raw ag2405 open at the roll bar)", nw.Enter.Average, 5100)
	if nw.EnterAt < rollMS || nw.EnterAt >= rollMS+60_000 {
		t.Errorf("new leg enter time %d want the roll bar open %d (+latency)", nw.EnterAt, rollMS)
	}
	a, b = rollHeld(env, inss)
	scnExact(t, "ag2404 after the roll bar", a, 0)
	scnExact(t, "ag2405 after the roll bar", b, 2)
	if n := countEvents(env, strat.EvtOrderRejected); n != 0 {
		t.Errorf("unexpected rejections: %d", n)
	}
}

// An old contract locked at its lower limit takes no sell: the close stays pending (the new leg is held, the
// position is neither flat nor doubled) and fills at the first bar that is not locked; the new leg fills on that
// same bar.
func TestScenarioRollOldLegDeferredByLimitLock(t *testing.T) {
	env, feed, inss, od := rollSetup(t, "auto")
	store := newRollRawStore(env)
	lock := map[string]any{"limit_up": 5300.0, "limit_down": 4800.0}
	store.add(inss[1],
		scnBar{At: "2024-03-06 21:00", C: 4800, Values: lock},
		scnBar{At: "2024-03-06 22:00", C: 4800, Values: lock},
		scnBar{At: "2024-03-07 09:00", O: 4850, H: 4900, L: 4840, C: 4880, Values: lock})
	type pos struct{ a, b float64 }
	var seq []pos
	step := func(bar scnBar) {
		feed.feed(bar)
		a, b := rollHeld(env, inss)
		seq = append(seq, pos{a, b})
	}
	step(scnBar{At: "2024-03-06 21:00", C: 5100})
	if od.Status >= ormo.InOutStatusFullExit {
		t.Fatalf("closed on a bar locked at the lower limit: exit=%v", od.Exit.Average)
	}
	if od.ExitTag != core.ExitTagRoll {
		t.Fatalf("the pending exit carries the roll tag: %q", od.ExitTag)
	}
	if n := len(env.OpenOrders()); n != 1 {
		t.Fatalf("the new leg must wait for the old leg: %d open orders", n)
	}
	step(scnBar{At: "2024-03-06 22:00", C: 5100})
	if od.Status >= ormo.InOutStatusFullExit {
		t.Fatalf("closed on the second locked bar")
	}
	step(scnBar{At: "2024-03-07 09:00", O: 5110, H: 5120, L: 5100, C: 5115})
	if od.Status != ormo.InOutStatusFullExit {
		t.Fatalf("not closed once the lock is gone: status=%d", od.Status)
	}
	scnExact(t, "old leg exit price (raw open of the first unlocked bar)", od.Exit.Average, 4850)
	nw := env.oneOpen()
	scnExact(t, "new leg filled", nw.Enter.Filled, 2)
	scnExact(t, "new leg price", nw.Enter.Average, 5110)
	// held quantity at the end of each bar: never flat, never doubled
	want := []pos{{2, 0}, {2, 0}, {0, 2}}
	for i, w := range want {
		if seq[i] != w {
			t.Errorf("bar %d: ag2404/ag2405 = %v want %v", i, seq[i], w)
		}
	}
	if n := countEvents(env, strat.EvtOrderRejected); n != 0 {
		t.Errorf("a deferral inside the bound must not reject: %d", n)
	}
}

// A suspended old contract takes no exit either.
func TestScenarioRollOldLegDeferredBySuspension(t *testing.T) {
	env, feed, inss, od := rollSetup(t, "close_only")
	store := newRollRawStore(env)
	store.add(inss[1],
		scnBar{At: "2024-03-06 21:00", C: 5001, Values: map[string]any{"status": "suspended"}},
		scnBar{At: "2024-03-06 22:00", O: 5003, H: 5004, L: 5000, C: 5002})
	feed.feed(scnBar{At: "2024-03-06 21:00", C: 5100})
	if od.Status >= ormo.InOutStatusFullExit {
		t.Fatalf("closed while suspended")
	}
	feed.feed(scnBar{At: "2024-03-06 22:00", C: 5100})
	if od.Status != ormo.InOutStatusFullExit {
		t.Fatalf("not closed after the suspension: status=%d", od.Status)
	}
	scnExact(t, "exit price", od.Exit.Average, 5003)
}

// The retry bound is exhausted: the position is closed at the old contract's last known price (the last bar
// the run saw of it, 5000), the strategy gets EvtOrderRejected with the entry tag, and the new leg goes in on the
// bar of the fallback.
func TestScenarioRollRetryBoundExhaustedFallsBack(t *testing.T) {
	env, feed, inss, od := rollSetup(t, "auto")
	rollRetries(env, 2)
	store := newRollRawStore(env)
	lock := map[string]any{"limit_up": 5300.0, "limit_down": 4800.0}
	for _, at := range []string{"2024-03-06 21:00", "2024-03-06 22:00", "2024-03-07 09:00", "2024-03-07 13:00"} {
		store.add(inss[1], scnBar{At: at, C: 4800, Values: lock})
	}
	for _, at := range []string{"2024-03-06 21:00", "2024-03-06 22:00"} {
		feed.feed(scnBar{At: at, C: 5100})
		if od.Status >= ormo.InOutStatusFullExit {
			t.Fatalf("closed early at %s", at)
		}
	}
	if countEvents(env, strat.EvtOrderRejected) != 0 {
		t.Fatalf("rejected inside the bound")
	}
	// the roll bar and two retry bars: the third refusal exhausts the bound
	feed.feed(scnBar{At: "2024-03-07 09:00", O: 5120, H: 5130, L: 5110, C: 5125})
	if od.Status != ormo.InOutStatusFullExit || od.ExitTag != core.ExitTagRoll {
		t.Fatalf("fallback close: status=%d tag=%q", od.Status, od.ExitTag)
	}
	scnExact(t, "fallback exit price (last known price of ag2404)", od.Exit.Average, 5000)
	var rej *strat.Rejection
	for _, ev := range env.events {
		if ev.Kind == strat.EvtOrderRejected && ev.Reject != nil && ev.Reject.Reason == orders.RejectRollCloseDeferred {
			rej = ev.Reject
		}
	}
	if rej == nil || rej.Enter || rej.Tag != "long" || rej.OrderID != od.ID {
		t.Fatalf("rejection event: %+v", rej)
	}
	nw := env.oneOpen()
	scnExact(t, "new leg filled", nw.Enter.Filled, 2)
	scnExact(t, "new leg price", nw.Enter.Average, 5120)
	a, b := rollHeld(env, inss)
	scnExact(t, "ag2404 held", a, 0)
	scnExact(t, "ag2405 held", b, 2)
}

// An old contract without a bar at the roll bar (expired, not trading): closed at once at its last known price,
// no retry, the new leg fills at the roll bar open.
func TestScenarioRollOldContractWithoutBarFallsBackAtOnce(t *testing.T) {
	env, feed, inss, od := rollSetup(t, "auto")
	store := newRollRawStore(env)
	feed.feed(scnBar{At: "2024-03-06 21:00", O: 5100, H: 5110, L: 5090, C: 5105})
	if store.read != 1 {
		t.Errorf("old contract bar reads: %d", store.read)
	}
	if od.Status != ormo.InOutStatusFullExit {
		t.Fatalf("old leg not closed: status=%d", od.Status)
	}
	scnExact(t, "exit price (last known price)", od.Exit.Average, 5000)
	nw := env.oneOpen()
	scnExact(t, "new leg price", nw.Enter.Average, 5100)
	if n := countEvents(env, strat.EvtOrderRejected); n != 0 {
		t.Errorf("no-bar fallback emits no rejection, got %d", n)
	}
	a, b := rollHeld(env, inss)
	scnExact(t, "ag2404 held", a, 0)
	scnExact(t, "ag2405 held", b, 2)
}
