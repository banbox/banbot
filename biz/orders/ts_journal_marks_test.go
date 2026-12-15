package orders

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

// Mark tests. Each drives the end of a projection page (settleAndSavePage) the way an idle poll does: the journal
// is persisted and settled, then ONE change arrives through the snapshot, the records, the pending list or the
// strategy's staged writes, with no event folded (a fold is a wide Lock section that marks everything and would
// hide a missing mark). The settle must then save, and the file must equal the memory. The backstop is held off,
// so a mark that is missing leaves the file behind and the test fails on exactly that mark.

const rigLot = ledger.VirtualLotID("L1")

type markRig struct {
	t       testing.TB
	m       *TSOrderMgr
	page    exacct.TimeSeriesProjectionPage
	records map[string]exacct.TimeSeriesProjectionRecord
	restore bool
	key     string
}

// noArchiveCommitter is the live committer without the order-history archive (a database).
type noArchiveCommitter struct{ *journalCommitter }

func (noArchiveCommitter) archives() bool { return false }

func rigRecord(lot ledger.VirtualLotID) exacct.TimeSeriesProjectionRecord {
	payload, _ := json.Marshal(TimeSeriesEntryPayload{QuantitySteps: 10, Request: strat.EnterReq{Amount: 1}, SID: 1})
	return exacct.TimeSeriesProjectionRecord{TimeSeriesLotKey: exacct.TimeSeriesLotKey{Strategy: "a", Lot: lot},
		Metadata: exacct.TimeSeriesMetadata{OrderID: 1, StrategyName: "ts", Symbol: "BTC", TimeFrame: "1m", CreatedMS: 1, Payload: payload}}
}

// newMarkRig builds a manager holding one open lot L1 (10 steps entered, 10 held at the owner), already settled
// and persisted. tune adjusts the journal before the baseline save.
func newMarkRig(t testing.TB, tune func(r *markRig, lot *HubProjectedLot)) *markRig {
	t.Helper()
	m := hubProjectionTestManager(t)
	m.commit = noArchiveCommitter{&journalCommitter{path: m.Config.StatePath}}
	clock := &witnessClock{t: time.Unix(1000, 0)}
	m.witness.now, m.witness.every, m.witness.next = clock.now, time.Hour, clock.t.Add(time.Hour) // no backstop
	r := &markRig{t: t, m: m, records: map[string]exacct.TimeSeriesProjectionRecord{}, key: hubLotKey("a", rigLot)}
	lot := &HubProjectedLot{Record: rigRecord(rigLot), LotTotals: LotTotals{Entered: 10}, EntryCost: dnum.NewFromInt(1000), EntryMS: 1}
	m.Journal.Lots[r.key] = lot
	m.Journal.Cursor, m.Journal.EndNotifyInit = 5, true
	r.records[r.key] = lot.Record
	r.page.Snapshot.Checkpoint = 5
	r.page.Snapshot.Lots = []ledger.VirtualLot{{Strategy: "a", ID: rigLot, SignedSteps: 10}}
	if tune != nil {
		tune(r, lot)
	}
	// the settle that follows every fold, then the save that marks it durable: from here the poll is idle
	r.settle()
	r.settle()
	if r.settle() != 0 {
		t.Fatal("the rig is not idle after its settling saves")
	}
	return r
}

func (r *markRig) settle() int64 {
	r.t.Helper()
	before := r.m.JournalSaves()
	if _, _, err := r.m.settleAndSavePage(r.page, r.records, r.restore); err != nil {
		r.t.Fatal(err)
	}
	return r.m.JournalSaves() - before
}

// persisted fails unless the settle saved once and the file holds exactly the memory.
func (r *markRig) persisted() { r.t.Helper(); r.persistedN(1) }

// persistedN is persisted for a settle that saves n times (the takeover adoption saves, and so does the page end).
func (r *markRig) persistedN(n int64) {
	r.t.Helper()
	if got := r.settle(); got != n {
		r.t.Fatalf("the settle saved %d times, want %d: the change was not marked", got, n)
	}
	r.fileEqualsMemory()
	if n := r.settle(); n != 0 {
		r.t.Fatalf("the poll after the save wrote %d times: it is not idle again", n)
	}
}

func (r *markRig) fileEqualsMemory() {
	r.t.Helper()
	disk, err := os.ReadFile(r.m.Config.StatePath)
	if err != nil {
		r.t.Fatal(err)
	}
	mem, err := json.Marshal(&r.m.Journal)
	if err != nil {
		r.t.Fatal(err)
	}
	if !bytes.Equal(disk, mem) {
		r.t.Fatalf("the file differs from the journal in memory:\n%s", firstDiff(disk, mem))
	}
}

func (r *markRig) lot() *HubProjectedLot { return r.m.Journal.Lots[r.key] }

// flat makes the rig's lot flat at the owner (held 0) and fully exited in the journal.
func (r *markRig) flat(lot *HubProjectedLot) {
	lot.Exited = 10
	r.page.Snapshot.Lots = nil
}

// l.Record = r: the owner's latest definition of a lot differs from the journaled one.
func TestMarkRecordChange(t *testing.T) {
	r := newMarkRig(t, nil)
	latest := r.records[r.key]
	latest.Metadata.InitPrice = dnum.NewFromInt(7)
	r.records[r.key] = latest
	r.persisted()
	if !r.lot().Record.Metadata.InitPrice.Equal(dnum.NewFromInt(7)) {
		t.Fatal("the record was not installed")
	}
}

// persistState models a journal read from disk that differs from what the settle derives: fn changes the state
// and persists it, in a section that does not mark (a restart, or an older journal).
func (r *markRig) persistState(fn func()) {
	r.t.Helper()
	r.m.Mu.LockClean()
	fn()
	err := r.m.saveLocked()
	r.m.Mu.Unlock()
	if err != nil {
		r.t.Fatal(err)
	}
}

// lot.Terminal: the owner dropped the pending definition of a flat, archived lot.
func TestMarkTerminal(t *testing.T) {
	r := newMarkRig(t, func(r *markRig, lot *HubProjectedLot) {
		lot.Exited, lot.Archived = 10, true
		r.page.Snapshot.Lots = nil
		r.m.Pending[r.key] = ledger.PendingDefinition{Order: ledger.PendingOrder{Strategy: "a", Lot: rigLot, Entry: ledger.EligibleIntent{QuantitySteps: 10, FilledSteps: 10}}}
	})
	if r.lot().Terminal {
		t.Fatal("a lot with a pending definition is not terminal")
	}
	delete(r.m.Pending, r.key)
	r.persisted()
	if !r.lot().Terminal {
		t.Fatal("the lot did not become terminal")
	}
}

// lot.Archived: a flat, terminal lot becomes history once the page is fully replayed.
func TestMarkArchived(t *testing.T) {
	r := newMarkRig(t, func(r *markRig, lot *HubProjectedLot) {
		lot.Exited = 10
		r.page.Snapshot.Lots = nil
		r.page.Snapshot.Checkpoint = 6 // the page is ahead of the journal: not fully replayed yet
	})
	if !r.lot().Terminal || r.lot().Archived {
		t.Fatalf("precondition: terminal=%v archived=%v", r.lot().Terminal, r.lot().Archived)
	}
	r.page.Snapshot.Checkpoint = 5
	r.persisted()
	if !r.lot().Archived {
		t.Fatal("the lot was not archived")
	}
}

// Journal.EndNotifyInit: the first complete page of a journal that predates entry-end callbacks.
func TestMarkEndNotifyInit(t *testing.T) {
	r := newMarkRig(t, nil)
	r.persistState(func() { r.m.Journal.EndNotifyInit = false })
	r.persisted()
	if !r.m.Journal.EndNotifyInit {
		t.Fatal("EndNotifyInit was not set")
	}
}

// Entry-end fields: an entry that ended without a fill is resolved once (a restore announces nothing, so no
// delivery save masks the mark).
func TestMarkEntryEndFields(t *testing.T) {
	r := newMarkRig(t, func(r *markRig, lot *HubProjectedLot) {
		lot.Entered, lot.EntryCost, lot.EndNotified, lot.Terminal = 0, dnum.Zero, false, false
		r.page.Snapshot.Lots = nil
		r.restore = true
		// the owner still holds the definition: an entry that is neither filled nor cancelled has not ended
		r.m.Pending[r.key] = ledger.PendingDefinition{Order: ledger.PendingOrder{Strategy: "a", Lot: rigLot, Entry: ledger.EligibleIntent{QuantitySteps: 10}}}
	})
	p := r.m.Pending[r.key]
	p.Order.Canceled = true // the entry ended
	r.m.Pending[r.key] = p
	r.persisted()
	if !r.lot().EndNotified || r.lot().EndTag == "" {
		t.Fatalf("the end was not resolved: %+v", r.lot())
	}
}

// End deliveries: a page that ended an entry saves before the deliveries are acted on, whatever any mark says.
func TestEndDeliveriesPageSavesBeforeDelivering(t *testing.T) {
	r := newMarkRig(t, func(r *markRig, lot *HubProjectedLot) {
		lot.Entered, lot.EntryCost, lot.EndNotified, lot.Terminal = 0, dnum.Zero, false, false
		r.page.Snapshot.Lots = nil
		r.m.Pending[r.key] = ledger.PendingDefinition{Order: ledger.PendingOrder{Strategy: "a", Lot: rigLot, Entry: ledger.EligibleIntent{QuantitySteps: 10}}}
	})
	p := r.m.Pending[r.key]
	p.Order.Canceled = true
	r.m.Pending[r.key] = p
	before := r.m.JournalSaves()
	ends, _, err := r.m.settleAndSavePage(r.page, r.records, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(ends) != 1 || r.m.JournalSaves() != before+1 || len(r.m.Journal.PendingDeliveries) != 1 {
		t.Fatalf("deliveries=%d saves=%d pending=%d", len(ends), r.m.JournalSaves()-before, len(r.m.Journal.PendingDeliveries))
	}
	r.fileEqualsMemory()
}

// lot.StratInfo: a strategy wrote Info keys (SetInfo) since the last poll.
func TestMarkStratInfoDrain(t *testing.T) {
	r := newMarkRig(t, nil)
	od, err := r.m.viewLocked(r.lot(), true) // the strategy's view of the order
	if err != nil {
		t.Fatal(err)
	}
	r.m.infoHook(1)(od, "note", "hello")
	r.persisted()
	if r.lot().StratInfo["note"] != "hello" {
		t.Fatalf("the strategy info was not journaled: %v", r.lot().StratInfo)
	}
}

// lot.ExitSig/ExitFull: a journal that carries the owner's explicit reduction command in its record but not yet
// the captured scope of it.
func TestMarkExitSig(t *testing.T) {
	r := newMarkRig(t, nil)
	latest := r.records[r.key]
	latest.Metadata.ExitQuantitySteps, latest.Metadata.ExitTag = 4, "exit"
	r.records[r.key] = latest
	r.persistState(func() { r.lot().Record, r.lot().ExitSig, r.lot().ExitFull = latest, "", false })
	r.persisted()
	if r.lot().ExitSig != "exit/4" || r.lot().ExitFull {
		t.Fatalf("the exit scope was not captured: %q %v", r.lot().ExitSig, r.lot().ExitFull)
	}
}

// Takeover lot creation: the owner adopted an external position of the take-over strategy.
func TestMarkTakeoverLot(t *testing.T) {
	r := newMarkRig(t, func(r *markRig, lot *HubProjectedLot) {
		r.m.Deps.Config = config.NewSpec(&config.Config{TakeOverStrat: "ts"})
		r.m.Jobs = map[TSJobIdentity]*strat.StratJob{{Strategy: "ts", Symbol: "BTC", TimeFrame: "1m"}: {Strat: &strat.TradeStrat{Spec: strat.Spec{Name: "ts"}}, Ins: &orm.Instrument{ID: 1}, TimeFrame: "1m"}}
	})
	k := hubLotKey("a", "T1")
	rec := rigRecord("T1")
	rec.Metadata.OrderID = 2
	r.records[k] = rec
	r.page.Snapshot.Lots = append(r.page.Snapshot.Lots, ledger.VirtualLot{Strategy: "a", ID: "T1", SignedSteps: 3})
	ins := r.m.Config.Bridge.Instruments["BTC"]
	// (the record type belongs to execution/store, which biz/orders must not import: build it through its JSON form)
	type attribution struct {
		ID                  string
		Strategy            ledger.StrategyID
		Lot                 ledger.VirtualLotID
		Instrument          ledger.Instrument
		ExpectedSignedSteps int64
		AtMS                int64
	}
	body, err := json.Marshal([]struct {
		Attribution   attribution
		Position      ledger.VirtualLot
		SourceEventID string
	}{{attribution{"tk1", "a", "T1", ins, 3, 9}, ledger.VirtualLot{CostBasis: dnum.NewFromInt(300)}, "e1"}})
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(body, &r.page.Takeovers); err != nil || len(r.page.Takeovers) != 1 {
		t.Fatal(err)
	}
	r.persistedN(2)
	if r.m.Journal.Lots[k] == nil {
		t.Fatal("the takeover lot was not created")
	}
}

// A lot whose entry ended (Entered 0, no pending definition once the owner dropped it).
func endedEntryRig(t *testing.T, tune func(r *markRig)) *markRig {
	return newMarkRig(t, func(r *markRig, lot *HubProjectedLot) {
		lot.Entered, lot.EntryCost, lot.EndNotified = 0, dnum.Zero, true
		lot.EndTag = "entry_ended"
		r.page.Snapshot.Lots = nil
		r.m.Pending[r.key] = ledger.PendingDefinition{Order: ledger.PendingOrder{Strategy: "a", Lot: rigLot, Entry: ledger.EligibleIntent{QuantitySteps: 10}}}
		if tune != nil {
			tune(r)
		}
	})
}

// ladder act() at the follow-up cleanup: the owner dropped the definition of a lot that still has a command in
// flight. The lot turns terminal in one settle; the next settle drops the follow-up and clears the plan's Cmd, a
// journal change that no save follows (orchestrate runs before the lot loop of the same settle).
func TestMarkLadderFollowupCleanup(t *testing.T) {
	r := endedEntryRig(t, nil)
	r.persistState(func() {
		r.m.Journal.Plans = map[string]*HubLotPlan{r.key: {Cmd: "c1"}}
		r.m.Journal.Followups = map[string]*HubFollowup{"c1": {Pending: &exacct.PendingCommand{ID: "c1"}, Kind: HubFollowupLadder}}
	})
	delete(r.m.Pending, r.key)
	if n := r.settle(); n != 1 { // the lot turns terminal
		t.Fatalf("terminal settle saved %d times", n)
	}
	if !r.lot().Terminal || r.m.Journal.Plans[r.key] == nil || r.m.Journal.Plans[r.key].Cmd != "c1" {
		t.Fatalf("precondition: terminal=%v plan=%+v", r.lot().Terminal, r.m.Journal.Plans[r.key])
	}
	r.persisted() // the cleanup
	if p := r.m.Journal.Plans[r.key]; p == nil || p.Cmd != "" || len(r.m.Journal.Followups) != 0 {
		t.Fatalf("the follow-up was not dropped: plan=%+v followups=%v", p, r.m.Journal.Followups)
	}
}

// ladder act() before a retry of a follow-up the journal lost: the retry clears the plan's Cmd and saves. A
// section that saved writes again at the page end, so the act() mark is redundant here; the test pins the file
// against the memory on this path.
func TestLadderLostFollowupRetryIsPersisted(t *testing.T) {
	r := endedEntryRig(t, nil)
	r.persistState(func() { r.m.Journal.Plans = map[string]*HubLotPlan{r.key: {Cmd: "gone"}} })
	r.persistedN(2)
	if p := r.m.Journal.Plans[r.key]; p == nil || p.Cmd != "" {
		t.Fatalf("plan=%+v", p)
	}
}

// MaxPftRate/MaxDrawDown: the running extremes move with the mark price of an open view.
func TestMarkProfitExtremes(t *testing.T) {
	r := newMarkRig(t, nil)
	r.m.marks = map[string]float64{"BTC": 150}
	r.persisted()
	if r.lot().MaxPftRate == 0 && r.lot().MaxDrawDown == 0 {
		t.Fatalf("the extremes did not move: %+v", r.lot())
	}
}

// BenchmarkSettlePage is the idle settle of a page: every lot's view is rebuilt on every page (the live rule).
func BenchmarkSettlePage(b *testing.B) {
	for _, n := range []int{1, 20, 200} {
		b.Run(fmt.Sprintf("%d_lots", n), func(b *testing.B) {
			m := hubProjectionTestManager(b)
			m.commit = noArchiveCommitter{&journalCommitter{path: m.Config.StatePath}}
			m.witness.every, m.witness.next = time.Hour, time.Now().Add(time.Hour)
			var page exacct.TimeSeriesProjectionPage
			records := map[string]exacct.TimeSeriesProjectionRecord{}
			m.Journal.Cursor, m.Journal.EndNotifyInit, page.Snapshot.Checkpoint = 5, true, 5
			for i := 0; i < n; i++ {
				id := ledger.VirtualLotID(fmt.Sprintf("L%d", i))
				rec := rigRecord(id)
				rec.Metadata.OrderID = int64(i + 1)
				key := hubLotKey("a", id)
				m.Journal.Lots[key] = &HubProjectedLot{Record: rec, LotTotals: LotTotals{Entered: 10}, EntryCost: dnum.NewFromInt(1000), EntryMS: 1}
				records[key] = rec
				page.Snapshot.Lots = append(page.Snapshot.Lots, ledger.VirtualLot{Strategy: "a", ID: id, SignedSteps: 10})
			}
			for i := 0; i < 3; i++ {
				if _, _, err := m.settleAndSavePage(page, records, false); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, _, err := m.settleAndSavePage(page, records, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
