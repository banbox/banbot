package trader

import (
	exacct "github.com/banbox/banbot/execution/account"

	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/testkit"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
)

func reviewMgr(t *testing.T) *orders.HubOrderMgr {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	m := &orders.HubOrderMgr{Ctx: ctx, Deps: &biz.RuntimeDeps{Env: &rtenv.Env{}}, Journal: orders.HubOrderJournal{Lots: map[string]*orders.HubProjectedLot{}, Plans: map[string]*orders.HubLotPlan{}}}
	m.Config.StatePath = filepath.Join(t.TempDir(), "robot.json")
	m.Config.Client = testkit.NewHubClient(filepath.Join(t.TempDir(), "absent.sock"))
	m.Config.Bridge.Instruments = map[string]ledger.Instrument{"BTC": {QuantityStep: dnum.NewFromInt(1), ContractSize: dnum.NewFromInt(1)}}
	return m
}

func reviewLot() *orders.HubProjectedLot {
	lot := &orders.HubProjectedLot{LotTotals: orders.LotTotals{Entered: 10}, EntryCost: dnum.NewFromInt(1000)}
	lot.Record.Metadata.Symbol = "BTC"
	return lot
}

func reviewPending(stop int64) ledger.PendingDefinition {
	var p ledger.PendingDefinition
	p.Order.ProtectionLevels = map[string]dnum.Dec{}
	p.Order.ProtectionDone = map[string]bool{}
	if stop > 0 {
		p.Specs = []ledger.PositionProtection{{Kind: ledger.StopLossProtection, Level: dnum.NewFromInt(stop)}}
		p.Order.ProtectionLevels[string(ledger.StopLossProtection)] = dnum.NewFromInt(stop)
	}
	return p
}

func TestHubLadderTinyRungMergedIntoNextRung(t *testing.T) {
	m := reviewMgr(t)
	l, err := orders.NewTPLadder(&strat.EnterReq{TakeProfits: []strat.TakeProfitTarget{{Price: 105, ExitRate: 0.3, MoveSLToBreakeven: true}, {Price: 110, ExitRate: 0.4}, {Price: 120, ExitRate: 0.3}}}, 100)
	if err != nil {
		t.Fatal(err)
	}
	p := reviewPending(0)
	p.Specs = []ledger.PositionProtection{l.TpSpec()}
	// 3 steps held: 0.3 -> floor(0.9)=0 steps, 0.4/1 -> floor(1.2)=1 step, so only rung 0 is skipped.
	got, need := m.LadderStep(*l, reviewLot(), p, 3)
	if !need || got.Index != 1 || got.Skipped != 1 || got.Remaining != 1 {
		t.Fatalf("rung not skipped: %+v need=%v", got, need)
	}
	if r := got.Rungs[1].ExitRate; r < 0.699 || r > 0.701 || !got.Rungs[1].MoveSLToBreakeven {
		t.Fatalf("share not merged: %+v", got.Rungs[1])
	}
	if l.Index != 0 || l.Rungs[1].ExitRate != 0.4 {
		t.Fatal("journaled ladder was mutated by a dry-run step")
	}
	spec := got.TpSpec()
	if !spec.Level.Equal(dnum.NewFromInt(110)) || spec.Rate.Sub(dnum.RequireFromString("0.7")).Abs().GreaterThan(dnum.RequireFromString("0.000001")) {
		t.Fatalf("installed spec %+v", spec)
	}
	// Merged rung 1 executes (0.7 of 3 -> 2 steps; 1 left): the last rung closes the rest, total intended 1.0.
	got.Advance()
	if last := got.TpSpec(); !last.Rate.Equal(dnum.NewFromInt(1)) || got.Remaining < 0.299 || got.Remaining > 0.301 {
		t.Fatalf("last rung %+v remaining %v", last, got.Remaining)
	}
	// A last rung is never skipped, however small the position.
	one := *l
	one.Index, one.Remaining = 2, 0.3
	one.SkipTinyRungs(1)
	if one.Index != 2 || one.Skipped != 0 {
		t.Fatal("last rung skipped")
	}
	// Large positions are untouched.
	if big, _ := m.LadderStep(*l, reviewLot(), p, 100); big.Index != 0 || big.Skipped != 0 {
		t.Fatalf("rung skipped on a large position: %+v", big)
	}
}

func TestHubLadderBreakevenReconcilesWithOwnerStop(t *testing.T) {
	m := reviewMgr(t)
	for _, short := range []bool{false, true} {
		l, _ := orders.NewTPLadder(&strat.EnterReq{Short: short, TakeProfits: []strat.TakeProfitTarget{{Price: 90, ExitRate: 0.5}, {Price: 110, ExitRate: 0.5}}}, 100)
		if short {
			l.Rungs = []strat.TakeProfitTarget{{Price: 95, ExitRate: 0.5}, {Price: 90, ExitRate: 0.5}}
		} else {
			l.Rungs = []strat.TakeProfitTarget{{Price: 105, ExitRate: 0.5}, {Price: 110, ExitRate: 0.5}}
		}
		l.Resolved, l.Index, l.Remaining, l.BEPending = true, 1, 0.5, true
		loose, tight := int64(90), int64(100)
		if short {
			loose = 110
		}
		p := reviewPending(loose)
		p.Specs = append(p.Specs, l.TpSpec())
		if _, need := m.LadderStep(*l, reviewLot(), p, 5); !need {
			t.Fatalf("short=%v: loose owner stop must keep the break-even pending", short)
		}
		p = reviewPending(tight)
		p.Specs = append(p.Specs, l.TpSpec())
		got, need := m.LadderStep(*l, reviewLot(), p, 5)
		if need || got.BEPending {
			t.Fatalf("short=%v: tight owner stop must settle the flag (no resend loop): %+v need=%v", short, got, need)
		}
		// Already tighter than break-even also settles it.
		p = reviewPending(tight + map[bool]int64{false: 2, true: -2}[short])
		p.Specs = append(p.Specs, l.TpSpec())
		if got, need = m.LadderStep(*l, reviewLot(), p, 5); need || got.BEPending {
			t.Fatalf("short=%v: tighter stop must settle the flag", short)
		}
	}
	// With the stop merely absent the flag stays and the tightening adds it.
	if !orders.LadderBEBlocked(orders.TpLadder{BEPending: true}, dnum.Zero) || orders.LadderBEBlocked(orders.TpLadder{BEPending: true}, dnum.NewFromInt(1)) || orders.LadderBEBlocked(orders.TpLadder{}, dnum.Zero) {
		t.Fatal("ladderBEBlocked")
	}
}

func TestHubPruneDropsCancelledOCOLoser(t *testing.T) {
	m := reviewMgr(t)
	m.Journal.Lots["a"] = &orders.HubProjectedLot{}
	m.Journal.Lots["b"] = &orders.HubProjectedLot{}
	m.Journal.Lots["c"] = &orders.HubProjectedLot{LotTotals: orders.LotTotals{Entered: 1}}
	m.Journal.Lots["d"] = &orders.HubProjectedLot{}
	m.Journal.Plans["a"] = &orders.HubLotPlan{OCOGroup: "g", OCOCancelled: true}
	m.Journal.Plans["b"] = &orders.HubLotPlan{OCOGroup: "g"}                                   // not yet cancelled
	m.Journal.Plans["c"] = &orders.HubLotPlan{OCOGroup: "g", OCOCancelled: true}               // has fills
	m.Journal.Plans["d"] = &orders.HubLotPlan{OCOGroup: "g", OCOCancelled: true, Cmd: "x/oco"} // in flight
	if err := m.PruneLocked(); err != nil {
		t.Fatal(err)
	}
	if m.Journal.Plans["a"] != nil || m.Journal.Plans["b"] == nil || m.Journal.Plans["c"] == nil || m.Journal.Plans["d"] == nil {
		t.Fatalf("plans after prune: %v", m.Journal.Plans)
	}
}

// An owner (or transport) refusal never stops the robot: the frozen command is
// retried with the same body, abandoned after hubFollowupAttempts, and a later
// reconciliation builds a fresh one once the back-off elapsed.
func TestHubFollowupRetryAbandonBackoff(t *testing.T) {
	m := reviewMgr(t)
	cmd := &exacct.PendingCommand{ID: "ts/s/1/lad", Action: exacct.PendingSetProtections}
	plan := &orders.HubLotPlan{Cmd: cmd.ID, Ladder: &orders.TpLadder{BEPending: true}}
	f := &orders.HubFollowup{Pending: cmd, Kind: orders.HubFollowupLadder, BE: true}
	m.Journal.Plans["k"] = plan
	m.Journal.Followups = map[string]*orders.HubFollowup{cmd.ID: f}
	now := time.Now()
	for i := 1; i < orders.HubFollowupAttempts; i++ {
		if err := m.SendFollowupLocked("k", plan, f, now); err != nil {
			t.Fatal(err)
		}
		if f.Attempts != i || plan.Cmd != cmd.ID || m.Journal.Followups[cmd.ID] == nil || !m.Backoff["k"].Until.After(now) {
			t.Fatalf("attempt %d: %+v", i, f)
		}
	}
	// Inside the back-off window a retry does nothing.
	pd := ledger.PendingDefinition{}
	if err := m.RetryFollowupLocked("k", plan, pd, now); err != nil || f.Attempts != orders.HubFollowupAttempts-1 {
		t.Fatal("retry ignored the back-off", f.Attempts, err)
	}
	if err := m.SendFollowupLocked("k", plan, f, now); err != nil {
		t.Fatal(err)
	}
	if plan.Cmd != "" || m.Journal.Followups[cmd.ID] != nil {
		t.Fatal("follow-up not abandoned")
	}
	if !plan.Ladder.BEPending {
		t.Fatal("abandoning must not settle the break-even flag")
	}
	b := m.Backoff["k"]
	if b == nil || b.Fails < 1 || !b.Until.After(now) || b.Until.After(now.Add(orders.HubFollowupMaxBackoff)) {
		t.Fatalf("back-off after abandon: %+v", b)
	}
	// The back-off grows but is capped.
	for i := 0; i < 20; i++ {
		m.FailFollowupLocked("k")
	}
	if got := time.Until(m.Backoff["k"].Until); got > orders.HubFollowupMaxBackoff {
		t.Fatal("back-off not capped", got)
	}
	if m.LastError() != nil {
		t.Fatal(m.LastError())
	}
}
