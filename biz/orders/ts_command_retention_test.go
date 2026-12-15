package orders

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

func (r *retentionRig) nowMS() int64 { return r.at.UnixMilli() }

// addCmd journals a finished entry command finished `age` ago under the key "a/entry/<id>".
func (r *retentionRig) addCmd(id string, age time.Duration, tune func(c *HubFrozenCommand)) string {
	r.m.Mu.Lock()
	defer r.m.Mu.Unlock()
	if r.m.Journal.Commands == nil {
		r.m.Journal.Commands = map[string]*HubFrozenCommand{}
	}
	n := len(r.m.Journal.Commands)
	c := historicalCommand(n + 50)
	c.OrderID = 9000 + int64(n)
	c.DoneMS = r.nowMS() - age.Milliseconds()
	if tune != nil {
		tune(c)
	}
	key := "a/entry/" + id
	r.m.Journal.Commands[key] = c
	return key
}

// sweep runs the retention scan at the rig's clock, as the end of a complete page does.
func (r *retentionRig) sweep() {
	r.m.Mu.LockClean()
	r.m.commandSweepAt = 0
	r.m.retireCommandsLocked(r.nowMS())
	r.m.Mu.Unlock()
}

// quiet settles the page until it is idle with the retention scans held off, so that what follows starts from a
// journal that is marked clean (a test's own Lock sections mark it changed).
func (r *retentionRig) quiet(t *testing.T) {
	t.Helper()
	r.m.commandSweepAt, r.m.tombstoneSweepAt = r.nowMS()+int64(time.Hour/time.Millisecond), r.nowMS()+int64(time.Hour/time.Millisecond)
	r.settle(t)
	r.settle(t)
	r.m.commandSweepAt, r.m.tombstoneSweepAt = 0, 0
}

func (r *retentionRig) has(key string) bool { _, ok := r.m.Journal.Commands[key]; return ok }

// A finished command leaves at finishedCommandRetention exactly, with a tombstone; the retirement is marked (the
// page saves once, the file equals the memory) and the poll after it is idle.
func TestMarkRetireFinishedCommands(t *testing.T) {
	r := newRetentionRig(t, 1)
	young := r.addCmd("young", finishedCommandRetention-time.Minute, nil)
	edge := r.addCmd("edge", finishedCommandRetention, nil)
	old := r.addCmd("old", 3*finishedCommandRetention, nil)
	r.quiet(t)
	before := r.saves()
	r.settle(t)
	if got := r.saves() - before; got != 1 {
		t.Fatalf("the retirement saved %d times, want 1: it was not marked", got)
	}
	r.fileEqualsMemory(t)
	if !r.has(young) || r.has(edge) || r.has(old) {
		t.Fatalf("boundary: young=%v edge=%v old=%v", r.has(young), r.has(edge), r.has(old))
	}
	if _, ok := r.m.Journal.RetiredCommands[edge]; !ok {
		t.Fatal("no tombstone for the retired command")
	}
	if _, ok := r.m.Journal.RetiredCommands[young]; ok {
		t.Fatal("tombstone for a command that stayed")
	}
	r.m.commandSweepAt = 0
	before = r.saves()
	r.settle(t)
	if r.saves() != before {
		t.Fatal("the poll after the retirement is not idle")
	}
}

// Unfinished commands, commands of an open order, of a pending plan or of an undelivered callback never go.
func TestFinishedCommandsOfLiveOrdersAreKept(t *testing.T) {
	r := newRetentionRig(t, 1) // lot L0 is closed (order 1), L1 and L2 are open (orders 2 and 3)
	ancient := 100 * finishedCommandRetention
	unfinished := r.addCmd("unfinished", ancient, func(c *HubFrozenCommand) { c.Done = false })
	openOrder := r.addCmd("open-order", ancient, func(c *HubFrozenCommand) { c.OrderID = 2 })
	openExit := r.addCmd("open-exit", ancient, func(c *HubFrozenCommand) {
		c.Pending, c.OrderID = nil, 0
		c.Exit = &exacct.TimeSeriesExitCommand{ID: "x", OrderID: 3}
	})
	plan := r.addCmd("plan", ancient, func(c *HubFrozenCommand) { c.Pending.Lot = "L0" })
	delivery := r.addCmd("delivery", ancient, func(c *HubFrozenCommand) { c.OrderID = 1 })
	r.m.Mu.Lock()
	r.m.Journal.Plans = map[string]*HubLotPlan{hubLotKey("a", "L0"): {OCOGroup: "g"}}
	r.m.Journal.PendingDeliveries = []hubOrderDelivery{{Order: &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1}}}}
	r.m.Mu.Unlock()
	r.sweep()
	for name, key := range map[string]string{"unfinished": unfinished, "open-order": openOrder, "open-exit": openExit, "plan": plan, "delivery": delivery} {
		if !r.has(key) {
			t.Fatalf("%s: a command that something still refers to was evicted", name)
		}
	}
	r.m.Mu.Lock()
	r.m.Journal.PendingDeliveries, r.m.Journal.Plans = nil, nil
	r.m.Mu.Unlock()
	r.sweep()
	if r.has(plan) || r.has(delivery) {
		t.Fatal("finished commands of settled work stayed")
	}
	if !r.has(unfinished) || !r.has(openOrder) || !r.has(openExit) {
		t.Fatal("unfinished or open-order commands were evicted")
	}
}

// Over the cap the oldest finished commands go first, even if still young; unfinished ones never do, and a table
// that only unfinished commands fill is not evicted but warned about and counted.
func TestCommandCap(t *testing.T) {
	r := newRetentionRig(t, 1)
	const extra = 7
	var keys []string
	for i := 0; i < maxJournalCommands+extra; i++ {
		keys = append(keys, r.addCmd(fmt.Sprintf("c%05d", i), time.Hour+time.Duration(maxJournalCommands+extra-i)*time.Second, nil))
	}
	r.sweep()
	if len(r.m.Journal.Commands) != maxJournalCommands {
		t.Fatalf("kept %d commands, want the cap %d", len(r.m.Journal.Commands), maxJournalCommands)
	}
	for i, key := range keys {
		if r.has(key) != (i >= extra) {
			t.Fatalf("command %d: kept=%v: the oldest must go first", i, r.has(key))
		}
	}
	if len(r.m.Journal.RetiredCommands) != extra || r.m.CommandCapHits() != 0 {
		t.Fatalf("tombstones=%d hits=%d", len(r.m.Journal.RetiredCommands), r.m.CommandCapHits())
	}

	r = newRetentionRig(t, 1)
	for i := 0; i < maxJournalCommands+extra; i++ {
		r.addCmd(fmt.Sprintf("u%05d", i), 100*finishedCommandRetention, func(c *HubFrozenCommand) { c.Done = false })
	}
	r.sweep()
	if len(r.m.Journal.Commands) != maxJournalCommands+extra || len(r.m.Journal.RetiredCommands) != 0 {
		t.Fatal("unfinished commands were evicted by the cap")
	}
	if r.m.CommandCapHits() != 1 {
		t.Fatalf("the over-cap table was not surfaced: hits=%d", r.m.CommandCapHits())
	}
}

// A command id that was executed and dropped is refused, not executed again, also after a restart (the journal
// file alone); approval evidence answers hub_expired for it.
func TestRetiredCommandIsNotExecutedAgain(t *testing.T) {
	r := newRetentionRig(t, 1)
	m := r.m
	exit := &strat.ExitReq{CommandID: "exit-1", StratName: "ts"}
	m.Mu.Lock()
	m.Journal.Commands = map[string]*HubFrozenCommand{}
	m.Journal.Writers = map[ledger.StrategyID]*hubWriter{"a": {}}
	_, err := m.exitLockedMode("BTC", "1m", exit, false)
	frozen := m.Journal.Commands["a/exit/exit-1"]
	m.Mu.Unlock()
	if err != nil || frozen == nil {
		t.Fatalf("freezing the exit: %v %v", frozen, err)
	}
	m.Mu.Lock()
	m.finishCommandLocked(frozen, false)
	m.Mu.Unlock()

	r.sweep() // finished just now: stays, and a replay is the idempotent answer
	m.Mu.Lock()
	_, err = m.exitLockedMode("BTC", "1m", exit, false)
	m.Mu.Unlock()
	if err != nil || len(m.Journal.Commands) != 1 {
		t.Fatalf("replay within the retention: %v", err)
	}

	r.advance(finishedCommandRetention + time.Minute)
	r.sweep()
	if len(m.Journal.Commands) != 0 || len(m.Journal.RetiredCommands) != 1 {
		t.Fatalf("not retired: %d commands, %d tombstones", len(m.Journal.Commands), len(m.Journal.RetiredCommands))
	}
	body, _ := json.Marshal(&m.Journal)
	m2 := hubProjectionTestManager(t)
	if err := json.Unmarshal(body, &m2.Journal); err != nil {
		t.Fatal(err)
	}
	for name, mgr := range map[string]*TSOrderMgr{"same-process": m, "restart": m2} {
		mgr.Mu.Lock()
		_, err = mgr.exitLockedMode("BTC", "1m", exit, false)
		n := len(mgr.Journal.Commands)
		mgr.Mu.Unlock()
		if err != ErrCommandRetired || n != 0 {
			t.Fatalf("%s: replay of a retired id: err=%v commands=%d (a second command was frozen or accepted)", name, err, n)
		}
		if ev, ok := mgr.McpApprovalEvidence("ts", "exit-1", 5); !ok || ev.Status != ApprovalEvidenceExpired {
			t.Fatalf("%s: evidence of a retired id: %+v %v", name, ev, ok)
		}
		if _, ok := mgr.McpApprovalEvidence("ts", "never-seen", 5); ok {
			t.Fatalf("%s: evidence for an id that never existed", name)
		}
	}
}

// The entry path refuses a retired id and answers a frozen one from the table.
func TestRetiredEntryIsRefused(t *testing.T) {
	r := newRetentionRig(t, 1)
	m := r.m
	r.addCmd("e-live", time.Minute, func(c *HubFrozenCommand) { c.Hash, c.OrderID = "h", 5 })
	m.Mu.Lock()
	defer m.Mu.Unlock()
	m.Journal.RetiredCommands = map[string]int64{"a/entry/e-1": r.nowMS()}
	e := &hubEntry{req: &strat.EnterReq{CommandID: "e-1"}, key: "a/entry/e-1"}
	if id, replayed, err := m.replayedEntryLocked(e); !replayed || err != ErrCommandRetired || id != 0 {
		t.Fatalf("retired entry: id=%d replayed=%v err=%v", id, replayed, err)
	}
	e = &hubEntry{req: &strat.EnterReq{CommandID: "e-live"}, key: "a/entry/e-live", hash: "h"}
	if id, replayed, err := m.replayedEntryLocked(e); !replayed || err != nil || id != 5 {
		t.Fatalf("frozen entry: id=%d replayed=%v err=%v", id, replayed, err)
	}
	e = &hubEntry{req: &strat.EnterReq{CommandID: "e-new"}, key: "a/entry/e-new"}
	if _, replayed, err := m.replayedEntryLocked(e); replayed || err != nil {
		t.Fatalf("new entry: replayed=%v err=%v", replayed, err)
	}
}

// Approval evidence stays available for the retention period and is "expired" after it.
func TestApprovalEvidenceLifetime(t *testing.T) {
	r := newRetentionRig(t, 1)
	m := r.m
	key := r.addCmd("approval/42", time.Minute, func(c *HubFrozenCommand) {
		c.Pending.ID, c.Pending.Strategy, c.OrderID = "approval/42", "a", 42
	})
	if ev, ok := m.McpApprovalEvidence("ts", "approval/42", 0); !ok || ev.Status != "hub_acknowledged" || ev.OrderID != 42 {
		t.Fatalf("evidence while retained: %+v %v", ev, ok)
	}
	r.advance(finishedCommandRetention - 2*time.Minute)
	r.sweep()
	if !r.has(key) {
		t.Fatal("evidence dropped before its retention")
	}
	r.advance(5 * time.Minute)
	r.sweep()
	if r.has(key) {
		t.Fatal("evidence kept past its retention")
	}
	if ev, ok := m.McpApprovalEvidence("ts", "approval/42", 0); !ok || ev.Status != ApprovalEvidenceExpired {
		t.Fatalf("evidence after retention: %+v %v", ev, ok)
	}
}

// Finished edits are never replayed: they leave by age without a tombstone, even while their order is open.
func TestFinishedEditsLeaveWithoutTombstone(t *testing.T) {
	r := newRetentionRig(t, 1)
	edit := r.addCmd("e1", 2*finishedCommandRetention, func(c *HubFrozenCommand) {
		c.Pending.Action, c.OrderID = exacct.PendingSetProtections, 2 // order 2 is open
	})
	r.sweep()
	if r.has(edit) || len(r.m.Journal.RetiredCommands) != 0 {
		t.Fatalf("edit kept=%v tombstones=%d", r.has(edit), len(r.m.Journal.RetiredCommands))
	}
}

// Tombstones are forgotten after retiredCommandMemory and, beyond maxRetiredCommands, oldest first; both marked.
func TestRetiredCommandTombstoneBounds(t *testing.T) {
	r := newRetentionRig(t, 1)
	m := r.m
	m.Mu.Lock()
	m.Journal.RetiredCommands = map[string]int64{"old": r.nowMS() - retiredCommandMemory.Milliseconds(), "fresh": r.nowMS()}
	m.Mu.Unlock()
	r.quiet(t)
	before := r.saves()
	r.settle(t)
	if _, ok := m.Journal.RetiredCommands["old"]; ok || len(m.Journal.RetiredCommands) != 1 {
		t.Fatalf("tombstone past its memory stayed: %v", m.Journal.RetiredCommands)
	}
	if r.saves()-before != 1 {
		t.Fatalf("the forget saved %d times: it was not marked", r.saves()-before)
	}
	r.fileEqualsMemory(t)

	m.Mu.Lock()
	m.Journal.RetiredCommands = map[string]int64{}
	for i := 0; i < maxRetiredCommands+5; i++ {
		m.Journal.RetiredCommands[fmt.Sprintf("k%06d", i)] = r.nowMS() - int64(maxRetiredCommands+5-i)
	}
	m.Mu.Unlock()
	r.quiet(t)
	before = r.saves()
	r.settle(t)
	if r.saves()-before != 1 {
		t.Fatalf("the cap trim saved %d times: it was not marked", r.saves()-before)
	}
	if len(m.Journal.RetiredCommands) != maxRetiredCommands {
		t.Fatalf("tombstones=%d, want the cap", len(m.Journal.RetiredCommands))
	}
	if _, ok := m.Journal.RetiredCommands["k000000"]; ok {
		t.Fatal("the oldest tombstone stayed")
	}
	if _, ok := m.Journal.RetiredCommands["k000005"]; !ok {
		t.Fatal("a newer tombstone went")
	}
	r.fileEqualsMemory(t)
}

// A journal written before DoneMS and RetiredCommands existed loads; its finished commands start their retention
// at the first sweep (marked), and leave a day later.
func TestLegacyJournalCommandsStartRetention(t *testing.T) {
	r := newRetentionRig(t, 1)
	legacy := `{"Commands":{"a/entry/x":{"Hash":"h","Pending":{"ID":"x","Action":"create","Strategy":"a","Lot":"Lx"},"OrderID":77,"Done":true}}}`
	var j HubOrderJournal
	if err := json.Unmarshal([]byte(legacy), &j); err != nil {
		t.Fatal(err)
	}
	c := j.Commands["a/entry/x"]
	if c == nil || !c.Done || c.DoneMS != 0 || j.RetiredCommands != nil {
		t.Fatalf("legacy journal decoded as %+v", c)
	}
	r.m.Mu.Lock()
	r.m.Journal.Commands = j.Commands
	r.m.Mu.Unlock()
	r.quiet(t)
	before := r.saves()
	r.settle(t)
	if c.DoneMS != r.nowMS() || r.saves()-before != 1 {
		t.Fatalf("legacy stamp: DoneMS=%d saves=%d", c.DoneMS, r.saves()-before)
	}
	r.fileEqualsMemory(t)
	r.advance(finishedCommandRetention + time.Minute)
	r.m.commandSweepAt = 0
	r.settle(t)
	if r.has("a/entry/x") || len(r.m.Journal.RetiredCommands) != 1 {
		t.Fatal("legacy command never retired")
	}
}

// The scan is paced: between sweeps the idle page does not look at the table.
func TestCommandSweepIsPaced(t *testing.T) {
	r := newRetentionRig(t, 1)
	r.sweep()
	key := r.addCmd("late", 2*finishedCommandRetention, nil)
	r.m.Mu.LockClean()
	r.m.retireCommandsLocked(r.nowMS() + 1000)
	r.m.Mu.Unlock()
	if !r.has(key) {
		t.Fatal("the table was scanned again within commandSweepEvery")
	}
	r.advance(commandSweepEvery + time.Second)
	r.m.Mu.LockClean()
	r.m.retireCommandsLocked(r.nowMS())
	r.m.Mu.Unlock()
	if r.has(key) {
		t.Fatal("the table was not scanned after commandSweepEvery")
	}
}
