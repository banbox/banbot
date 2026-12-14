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
)

// settledRig is a manager holding `history` flat, archived lots and two open ones, settled once.
type settledRig struct {
	m       *TSOrderMgr
	page    exacct.TimeSeriesProjectionPage
	records map[string]exacct.TimeSeriesProjectionRecord
}

func newSettledRig(t testing.TB, history int) *settledRig {
	return newSettledRigWith(t, history, nil)
}

// newSettledRigWith is newSettledRig on a manager that tune has adjusted (nil: the live committer without the
// order archive).
func newSettledRigWith(t testing.TB, history int, tune func(*TSOrderMgr)) *settledRig {
	t.Helper()
	m := hubProjectionTestManager(t)
	m.commit = noArchiveCommitter{&journalCommitter{path: m.Config.StatePath}}
	if tune != nil {
		tune(m)
	}
	clock := &witnessClock{t: time.Unix(1000, 0)}
	m.witness.now, m.witness.every, m.witness.next = clock.now, time.Hour, clock.t.Add(time.Hour)
	r := &settledRig{m: m, records: map[string]exacct.TimeSeriesProjectionRecord{}}
	m.Journal.Cursor, m.Journal.EndNotifyInit = 5, true
	r.page.Snapshot.Checkpoint = 5
	for n := 0; n < history+2; n++ {
		lot := ledger.VirtualLotID(fmt.Sprintf("L%d", n))
		record := rigRecord(lot)
		record.Metadata.OrderID = int64(n + 1)
		key := hubLotKey("a", lot)
		l := &HubProjectedLot{Record: record, LotTotals: LotTotals{Entered: 10}, EntryCost: dnum.NewFromInt(1000), EntryMS: 1}
		if n < history { // closed and archived
			l.Exited, l.ExitCost, l.ExitMS, l.Terminal, l.Archived = 10, dnum.NewFromInt(1010), 2, true, true
		} else {
			r.page.Snapshot.Lots = append(r.page.Snapshot.Lots, ledger.VirtualLot{Strategy: "a", ID: lot, SignedSteps: 10})
			r.records[key] = record
		}
		m.Journal.Lots[key] = l
	}
	for i := 0; i < 3; i++ {
		r.settle(t)
	}
	return r
}

func (r *settledRig) settle(t testing.TB) {
	t.Helper()
	if _, _, err := r.m.settleAndSavePage(r.page, r.records, false); err != nil {
		t.Fatal(err)
	}
}

// BenchmarkSettlePageClosedHistory is one idle projection page (a poll without news) of a live manager: the settle plus its
// skipped save, with 2 open lots and `history` closed ones in the journal.
func BenchmarkSettlePageClosedHistory(b *testing.B) {
	for _, history := range []int{0, 20, 200, 2000} {
		b.Run(fmt.Sprint(history, "closed"), func(b *testing.B) {
			r := newSettledRig(b, history)
			r.m.Mu.LockClean()
			if err := r.m.saveLocked(); err != nil {
				b.Fatal(err)
			}
			r.m.Mu.Unlock()
			info, _ := os.Stat(r.m.Config.StatePath)
			body, _ := json.Marshal(&r.m.Journal)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				r.settle(b)
			}
			b.StopTimer()
			b.ReportMetric(float64(info.Size()), "journal-bytes")
			b.ReportMetric(float64(len(body)), "journal-json-bytes")
			b.ReportMetric(float64(len(r.m.Journal.Lots)), "journal-lots")
		})
	}
}
