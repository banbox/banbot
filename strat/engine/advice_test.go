package engine

import (
	"testing"

	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// passBridge is an AccountBridge that accepts every entry without recording it.
type passBridge struct{ strat.AccountBridge }

func (passBridge) ProbeEntry(strat.EntryProbe) strat.EntryVerdict { return strat.EntryVerdict{} }

func (passBridge) UnitValue(_ string, _ int32, price, _ float64) (float64, bool) { return price, true }

func submitEntry(tb testing.TB, job *strat.StratJob) {
	req := strat.EnterReq{Tag: "t", LegalCost: 500, StopLoss: 1900}
	if err := Of(job).SubmitEnter(&req); err != nil {
		tb.Fatal(err)
	}
	if len(Of(job).Eng().DropEntryRequests()) != 1 {
		tb.Fatal("the entry was not queued")
	}
}

// TestEntryWithoutAdviceAllocatesNothingMore pins the allocations of one accepted entry to those of an entry path
// that has no advice gate.
func TestEntryWithoutAdviceAllocatesNothingMore(t *testing.T) {
	job, _ := sizingJob(t, banexg.MarketLinear)
	jobStateOf(job).BindAccountBridge(passBridge{})
	const before = 2
	if got := testing.AllocsPerRun(1000, func() { submitEntry(t, job) }); got > before {
		t.Fatalf("%v allocations per entry, %v without an advice gate", got, before)
	}
}

func BenchmarkOpenOrder(b *testing.B) {
	t := new(testing.T)
	job, _ := sizingJob(t, banexg.MarketLinear)
	jobStateOf(job).BindAccountBridge(passBridge{})
	b.ReportAllocs()
	for b.Loop() {
		submitEntry(b, job)
	}
}
