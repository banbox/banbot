package orders

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm/ormo"
)

// clockCommitter is the live committer on a test clock (the retention of settled lots is measured on it).
type clockCommitter struct {
	noArchiveCommitter
	at *time.Time
}

func (c clockCommitter) now() time.Time { return *c.at }

type retentionRig struct {
	*settledRig
	at      *time.Time
	history []string // journal keys of the closed lots
	open    []string
}

// newRetentionRig is a settledRig on a test clock: `history` closed lots (orders 1..history) and two open ones.
func newRetentionRig(t *testing.T, history int) *retentionRig {
	t.Helper()
	at := time.Unix(1_000_000, 0)
	rig := &retentionRig{at: &at}
	rig.settledRig = newSettledRigWith(t, history, func(m *TSOrderMgr) {
		m.commit = clockCommitter{noArchiveCommitter{&journalCommitter{path: m.Config.StatePath}}, &at}
	})
	for n := 0; n < history+2; n++ {
		key := hubLotKey("a", ledger.VirtualLotID(fmt.Sprintf("L%d", n)))
		if n < history {
			rig.history = append(rig.history, key)
		} else {
			rig.open = append(rig.open, key)
		}
	}
	return rig
}

func (r *retentionRig) advance(d time.Duration) { *r.at = r.at.Add(d) }

func (r *retentionRig) saves() int64 { return r.m.JournalSaves() }

func (r *retentionRig) table(orderID int64) *ormo.InOutOrder {
	ods, lock := r.m.Deps.Orders.GetOpenODs(r.m.Deps.DefaultAccount)
	lock.Lock()
	defer lock.Unlock()
	return ods[orderID]
}

func (r *retentionRig) fileEqualsMemory(t *testing.T) {
	t.Helper()
	disk, err := os.ReadFile(r.m.Config.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	mem, _ := json.Marshal(&r.m.Journal)
	if string(disk) != string(mem) {
		t.Fatalf("the file differs from the journal in memory:\n%s", firstDiff(disk, mem))
	}
}

// A settled lot's view is built once; later pages leave it (and its entry in the open-order table) alone, while
// the open lots are rebuilt every page.
func TestSettledLotViewIsNotRebuilt(t *testing.T) {
	r := newRetentionRig(t, 3)
	closed, open := r.table(1), r.table(4)
	if closed == nil || open == nil {
		t.Fatal("views missing from the table")
	}
	r.m.Journal.Cursor = 6 // a later page: shared_checkpoint of a rebuilt view moves
	r.page.Snapshot.Checkpoint = 6
	r.settle(t)
	if r.table(1) != closed {
		t.Fatal("the view of a settled lot was rebuilt")
	}
	if r.table(4) == open {
		t.Fatal("the view of an open lot was not rebuilt")
	}
	if got := closed.Info["shared_checkpoint"]; got != int64(5) {
		t.Fatalf("a settled lot's view reports the cursor it was built on, got %v", got)
	}
}

// Anything that changes a settled lot's inputs rebuilds its view on the page that sees it.
func TestSettledLotViewIsRebuiltWhenTouched(t *testing.T) {
	stage := func(r *retentionRig, key string) {
		r.m.infoHook(1)(nil, "note", "hello")
	}
	record := func(r *retentionRig, key string) {
		latest := r.records[key]
		if latest.Metadata.OrderID == 0 { // closed lots are not in the page's records (they are not requested)
			latest = rigRecord("L0")
			latest.Metadata.OrderID = 1
		}
		latest.Metadata.InitPrice = latest.Metadata.InitPrice.Add(rigRecord("x").Metadata.InitPrice).Add(dnum.NewFromInt(1))
		r.records[key] = latest
	}
	seated := func(r *retentionRig, key string) {
		r.m.Mu.Lock()
		r.m.seatLotLocked(exacct.CommittedEvent{Kind: "OrderState"}, exacct.TimeSeriesLotKey{Strategy: "a", Lot: "L0"}, rigRecord("L0"), exacct.StrategyAcceptedEvent{})
		r.m.Mu.Unlock()
	}
	for name, touch := range map[string]func(*retentionRig, string){"strategy-info": stage, "record": record, "event": seated} {
		t.Run(name, func(t *testing.T) {
			r := newRetentionRig(t, 2)
			key, before := r.history[0], r.table(1)
			touch(r, key)
			r.settle(t)
			if r.table(1) == before {
				t.Fatal("the touched lot's view was not rebuilt")
			}
			if name == "strategy-info" && r.table(1).Info["note"] != "hello" {
				t.Fatal("the strategy's write did not reach the rebuilt view")
			}
		})
	}
}

// A settled lot leaves the journal only after settledLotRetention, with its table entry, its per-order records and
// a tombstone; the open lots stay. The change is marked: the settle saves once and the file equals the memory.
func TestMarkRetireSettledLots(t *testing.T) {
	r := newRetentionRig(t, 3)
	r.m.Journal.OrderKinds = map[string]map[string]ledger.IntentKind{
		"o-closed": {r.history[0]: ledger.EntryIntent},
		"o-shared": {r.history[1]: ledger.EntryIntent, r.open[0]: ledger.EntryIntent},
	}
	r.m.Journal.FillTotals = map[string]hubFillTotal{"o-closed": {Steps: 10}, "o-shared": {Steps: 4}}
	r.m.Mu.Lock()
	_ = r.m.saveLocked()
	r.m.Mu.Unlock()
	r.settle(t)

	r.advance(settledLotRetention - time.Minute)
	r.settle(t)
	if len(r.m.Journal.Lots) != 5 || len(r.m.Journal.Retired) != 0 {
		t.Fatalf("a lot was retired before its retention: %d lots", len(r.m.Journal.Lots))
	}

	r.advance(2 * time.Minute)
	before := r.saves()
	r.settle(t)
	if got := r.saves() - before; got != 1 {
		t.Fatalf("the retirement saved %d times, want 1: it was not marked", got)
	}
	r.fileEqualsMemory(t)
	if len(r.m.Journal.Lots) != 2 || len(r.m.Journal.Retired) != 3 {
		t.Fatalf("lots=%d retired=%d", len(r.m.Journal.Lots), len(r.m.Journal.Retired))
	}
	for n, key := range r.history {
		if _, ok := r.m.Journal.Retired[key]; !ok || r.table(int64(n+1)) != nil {
			t.Fatalf("lot %s: tombstone=%v table=%v", key, ok, r.table(int64(n+1)))
		}
	}
	for n, key := range r.open {
		if r.m.Journal.Lots[key] == nil || r.table(int64(len(r.history)+n+1)) == nil {
			t.Fatalf("open lot %s was dropped", key)
		}
	}
	if _, ok := r.m.Journal.OrderKinds["o-closed"]; ok || len(r.m.Journal.OrderKinds["o-shared"]) != 1 {
		t.Fatalf("per-order records: %v", r.m.Journal.OrderKinds)
	}
	if _, ok := r.m.Journal.FillTotals["o-closed"]; ok {
		t.Fatal("the fill totals of a retired order stayed")
	}
	if _, ok := r.m.Journal.FillTotals["o-shared"]; !ok {
		t.Fatal("the fill totals of an order that still has an open lot went")
	}
	if n := r.saves(); func() int64 { r.settle(t); return r.saves() }() != n {
		t.Fatal("the poll after the retirement is not idle")
	}
}

// What outside the lot still refers to it keeps it.
func TestSettledLotWithOpenReferencesIsKept(t *testing.T) {
	cases := map[string]func(r *retentionRig){
		"undelivered-callback": func(r *retentionRig) {
			r.m.Journal.PendingDeliveries = []hubOrderDelivery{{Order: &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1}}}}
		},
		"entry-drop": func(r *retentionRig) {
			r.m.Journal.EntryDrops = []hubOrderDelivery{{Order: &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1}}}}
		},
		"unfinished-command": func(r *retentionRig) {
			r.m.Journal.Commands = map[string]*HubFrozenCommand{"c": {OrderID: 1}}
		},
		"plan": func(r *retentionRig) {
			r.m.Journal.Plans = map[string]*HubLotPlan{r.history[0]: {OCOGroup: "g"}}
		},
	}
	for name, hold := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRetentionRig(t, 2)
			r.advance(2 * settledLotRetention)
			// the guard is exercised directly: the settle's own pruning would first drop a plan of a closed lot
			r.m.Mu.Lock()
			hold(r)
			r.m.retireSettledLotsLocked(r.at.UnixMilli())
			r.m.Mu.Unlock()
			if r.m.Journal.Lots[r.history[0]] == nil {
				t.Fatal("the lot was retired while something refers to it")
			}
		})
	}
	t.Run("finished-command", func(t *testing.T) {
		r := newRetentionRig(t, 1)
		r.m.Journal.Commands = map[string]*HubFrozenCommand{"c": {OrderID: 1, Done: true}}
		r.advance(2 * settledLotRetention)
		r.settle(t)
		if r.m.Journal.Lots[r.history[0]] != nil {
			t.Fatal("a finished command kept the lot")
		}
	})
}

// A lot that is touched again starts its retention afresh; a lot that is reopened is not settled.
func TestSettledLotTouchedAgainRestartsItsRetention(t *testing.T) {
	r := newRetentionRig(t, 1)
	r.advance(settledLotRetention - time.Minute)
	r.m.Mu.Lock()
	r.m.seatLotLocked(exacct.CommittedEvent{Kind: "OrderState"}, exacct.TimeSeriesLotKey{Strategy: "a", Lot: "L0"}, rigRecord("L0"), exacct.StrategyAcceptedEvent{})
	r.m.Mu.Unlock()
	r.settle(t) // rebuilt: settled again at this time
	r.advance(2 * time.Minute)
	r.settle(t)
	if r.m.Journal.Lots[r.history[0]] == nil {
		t.Fatal("the retention did not restart when the lot was touched")
	}
	r.advance(settledLotRetention)
	r.settle(t)
	if r.m.Journal.Lots[r.history[0]] != nil {
		t.Fatal("the lot was never retired")
	}
}

func lateOrderState(lot ledger.VirtualLotID) exacct.CommittedEvent {
	body, _ := json.Marshal(exacct.OrderStateEvent{OrderID: "late", State: ledger.OrderCanceled, Allocations: []ledger.FillAllocation{{Strategy: "a", Lot: lot, Kind: ledger.ExitIntent, Steps: 1}}})
	return exacct.CommittedEvent{ID: "late-event", Kind: "OrderState", Payload: body, Checkpoint: 6}
}

// An event that still arrives for a retired lot is ignored: it neither seats a fresh lot nor announces anything.
func TestEventForRetiredLotIsIgnored(t *testing.T) {
	r := newRetentionRig(t, 2)
	r.advance(2 * settledLotRetention)
	r.settle(t)
	if len(r.m.Journal.Retired) != 2 {
		t.Fatalf("setup: %d retired", len(r.m.Journal.Retired))
	}
	records := map[string]exacct.TimeSeriesProjectionRecord{r.history[0]: rigRecord("L0")}
	r.m.Mu.Lock()
	deliveries, err := r.m.foldEventLocked(lateOrderState("L0"), records, false)
	r.m.Mu.Unlock()
	if err != nil || len(deliveries) != 0 || r.m.Journal.Lots[r.history[0]] != nil {
		t.Fatalf("a late event for a retired lot: deliveries=%v err=%v seated=%v", deliveries, err, r.m.Journal.Lots[r.history[0]] != nil)
	}
}

// What a restart needs: the journal file alone. A new manager built from it restores the open lots, has none of the
// retired ones (the order history serves them), ignores their late events and forgets the tombstones after
// retiredLotMemory.
func TestRetiredLotsAcrossRestart(t *testing.T) {
	r := newRetentionRig(t, 3)
	r.advance(2 * settledLotRetention)
	r.settle(t)
	r.fileEqualsMemory(t)
	body, err := os.ReadFile(r.m.Config.StatePath)
	if err != nil {
		t.Fatal(err)
	}

	m2 := hubProjectionTestManager(t)
	m2.commit = noArchiveCommitter{&journalCommitter{path: m2.Config.StatePath}}
	if err := json.Unmarshal(body, &m2.Journal); err != nil {
		t.Fatal(err)
	}
	m2.Mu.Lock()
	err = m2.restoreViewsLocked()
	m2.Mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if len(m2.Journal.Lots) != 2 || len(m2.Journal.Retired) != 3 {
		t.Fatalf("restored lots=%d retired=%d", len(m2.Journal.Lots), len(m2.Journal.Retired))
	}
	ods, lock := m2.Deps.Orders.GetOpenODs(m2.Deps.DefaultAccount)
	lock.Lock()
	restored := len(ods)
	lock.Unlock()
	if restored != 2 {
		t.Fatalf("the open-order table holds %d views after the restart, want the 2 open lots", restored)
	}
	records := map[string]exacct.TimeSeriesProjectionRecord{r.history[2]: rigRecord("L2")}
	m2.Mu.Lock()
	deliveries, err := m2.foldEventLocked(lateOrderState("L2"), records, false)
	m2.Mu.Unlock()
	if err != nil || len(deliveries) != 0 || m2.Journal.Lots[r.history[2]] != nil {
		t.Fatalf("a retired lot came back after the restart: %v %v", deliveries, err)
	}
	// the open lots keep working: settle a page over the restored journal
	m2.Journal.EndNotifyInit = true
	page, recs := r.page, r.records
	if _, _, err := m2.settleAndSavePage(page, recs, false); err != nil {
		t.Fatal(err)
	}
	if len(m2.Journal.Lots) != 2 {
		t.Fatalf("the settle after the restart changed the lots: %d", len(m2.Journal.Lots))
	}
	// tombstones are forgotten after their memory
	later := time.Now().Add(retiredLotMemory + time.Hour)
	m2.commit = clockCommitter{noArchiveCommitter{&journalCommitter{path: m2.Config.StatePath}}, &later}
	if _, _, err := m2.settleAndSavePage(page, recs, false); err != nil {
		t.Fatal(err)
	}
	if len(m2.Journal.Retired) != 0 {
		t.Fatalf("tombstones outlived their memory: %d", len(m2.Journal.Retired))
	}
}

// A replay keeps every settled lot (its journal is memory only and its results must not depend on the clock).
func TestReplayKeepsSettledLots(t *testing.T) {
	r := newRetentionRig(t, 2)
	r.m.commit = replayRetention{clockCommitter{noArchiveCommitter{&journalCommitter{path: r.m.Config.StatePath}}, r.at}}
	r.advance(10 * settledLotRetention)
	r.settle(t)
	if len(r.m.Journal.Lots) != 4 || len(r.m.Journal.Retired) != 0 {
		t.Fatalf("a replay dropped lots: %d", len(r.m.Journal.Lots))
	}
}

type replayRetention struct{ clockCommitter }

func (replayRetention) capabilities() tsCapabilities { return tsCapabilities{KeepSettledLots: true} }
