package orders

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
)

// historicalCommand is a finished, acknowledged entry command of an order that is long closed.
func historicalCommand(i int) *HubFrozenCommand {
	return &HubFrozenCommand{
		Hash:    fmt.Sprintf("%064d", i),
		OrderID: int64(1000 + i),
		Done:    true,
		Pending: &exacct.PendingCommand{ID: fmt.Sprintf("cmd-%d", i), Action: exacct.PendingCreate, Strategy: "a", Lot: ledger.VirtualLotID(fmt.Sprintf("H%d", i)), Metadata: &exacct.TimeSeriesMetadata{OrderID: int64(1000 + i), StrategyName: "ts", Symbol: "BTC", TimeFrame: "1m", CreatedMS: 1}},
	}
}

// BenchmarkSettlePageCommandHistory is the idle settle of a journal that carries n finished commands of past
// days. journal_bytes is what every real save marshals and writes.
func BenchmarkSettlePageCommandHistory(b *testing.B) {
	for _, n := range []int{0, 10_000, 100_000} {
		b.Run(fmt.Sprintf("%d_commands", n), func(b *testing.B) {
			r := newMarkRig(b, nil)
			m := r.m
			at := time.Unix(2_000_000_000, 0)
			m.commit = clockCommitter{noArchiveCommitter{&journalCommitter{path: m.Config.StatePath}}, &at}
			m.Mu.Lock()
			if m.Journal.Commands == nil {
				m.Journal.Commands = map[string]*HubFrozenCommand{}
			}
			for i := 0; i < n; i++ {
				c := historicalCommand(i)
				ageCommand(c)
				m.Journal.Commands[fmt.Sprintf("a/entry/cmd-%d", i)] = c
			}
			m.Mu.Unlock()
			for i := 0; i < 4; i++ {
				r.settle()
			}
			saves := m.JournalSaves()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, _, err := m.settleAndSavePage(r.page, r.records, false); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if m.JournalSaves() != saves {
				b.Fatal("the idle poll wrote the journal")
			}
			body, _ := json.Marshal(&m.Journal)
			b.ReportMetric(float64(len(body)), "journal_bytes")
			b.ReportMetric(float64(len(m.Journal.Commands)), "commands_kept")
			m.Mu.Lock()
			var total int64
			for i := 0; i < 5; i++ {
				total += timeSave(m)
			}
			m.Mu.Unlock()
			b.ReportMetric(float64(total/5), "save_ns")
		})
	}
}

func timeSave(m *TSOrderMgr) int64 {
	t0 := time.Now()
	_ = m.saveLocked()
	return time.Since(t0).Nanoseconds()
}

func ageCommand(c *HubFrozenCommand) { c.DoneMS = 1 }
