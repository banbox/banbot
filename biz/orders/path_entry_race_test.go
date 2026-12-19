package orders

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
)

func raceOrder(id int64, sid int64) *ormo.InOutOrder {
	return &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id, Sid: sid, Symbol: "X", Strategy: "s", Timeframe: "4h", EnterTag: "e", EnterAt: id}}
}

// Entry races inside one bar count into AffectedOrders: several trigger entries of one instrument in a bar, entries
// that filled in a bar where another entry was refused for funds, and an OCO pair whose sides were both reachable.
// fillTrigger is what a filled trigger entry does to the tracker.
func (t *pathTracker) fillTrigger(od *ormo.InOutOrder, bar *orm.SeriesOHLCV) {
	t.noteTriggerEntry(od, bar)
	t.noteFill(od, bar, 1, 1, true, false)
}

func TestEntryRaceCounts(t *testing.T) {
	bar := func(ms int64) *orm.SeriesOHLCV { return &orm.SeriesOHLCV{Time: ms} }
	t.Run("one trigger entry per bar is no race", func(t *testing.T) {
		var tr pathTracker
		tr.fillTrigger(raceOrder(1, 1), bar(1000))
		tr.fillTrigger(raceOrder(2, 1), bar(2000))
		tr.fillTrigger(raceOrder(3, 2), bar(1000)) // another instrument, same bar
		if got := tr.snapshot(); got.AffectedOrders != 0 {
			t.Fatalf("got %+v", got)
		}
	})
	t.Run("several instruments with one entry each per bar is no race", func(t *testing.T) {
		var tr pathTracker
		for bt := int64(1); bt <= 5; bt++ {
			for sid := int64(1); sid <= 20; sid++ {
				tr.fillTrigger(raceOrder(bt*100+sid, sid), bar(bt*1000))
			}
		}
		if got := tr.snapshot(); got.AffectedOrders != 0 || got.MultiTriggerEntries != 0 {
			t.Fatalf("got %+v", got)
		}
	})
	t.Run("two trigger entries of one instrument in a bar", func(t *testing.T) {
		var tr pathTracker
		tr.fillTrigger(raceOrder(1, 1), bar(1000))
		tr.fillTrigger(raceOrder(2, 1), bar(1000))
		tr.fillTrigger(raceOrder(3, 1), bar(2000))
		if got := tr.snapshot(); got.AffectedOrders != 2 || got.MultiTriggerEntries != 2 {
			t.Fatalf("got %+v", got)
		}
	})
	t.Run("a funds refusal marks the trigger entries of that bar", func(t *testing.T) {
		var tr pathTracker
		tr.fillTrigger(raceOrder(1, 1), bar(1000))
		tr.fillTrigger(raceOrder(2, 2), bar(1000))
		tr.fillTrigger(raceOrder(3, 3), bar(2000))
		tr.noteFundsReject(1000)
		if got := tr.snapshot(); got.AffectedOrders != 2 || got.FundsRejectBars != 1 || got.FundsRejectEntries != 2 {
			t.Fatalf("got %+v", got)
		}
	})
	t.Run("a refused entry does not count", func(t *testing.T) {
		var tr pathTracker
		tr.fillTrigger(raceOrder(1, 1), bar(1000))
		tr.noteTriggerEntry(raceOrder(2, 1), bar(1000)) // refused by the ledger: no fill follows
		tr.noteFundsReject(1000)
		if got := tr.snapshot(); got.AffectedOrders != 1 || got.MultiTriggerEntries != 0 {
			t.Fatalf("got %+v", got)
		}
	})
	t.Run("an OCO pair with both sides reachable", func(t *testing.T) {
		var tr pathTracker
		tr.noteOCOBothReachable(raceOrder(1, 1))
		tr.fillTrigger(raceOrder(1, 1), bar(1000))
		tr.noteOCOBothReachable(raceOrder(2, 1)) // refused: no fill
		if got := tr.snapshot(); got.AffectedOrders != 1 || got.OCOBothReachable != 1 {
			t.Fatalf("got %+v", got)
		}
	})
	t.Run("an order in two races is counted once", func(t *testing.T) {
		var tr pathTracker
		tr.fillTrigger(raceOrder(1, 1), bar(1000))
		tr.fillTrigger(raceOrder(2, 1), bar(1000))
		tr.noteFundsReject(1000)
		tr.noteOCOBothReachable(raceOrder(1, 1))
		tr.noteFill(raceOrder(1, 1), bar(1000), 1, 1, true, false)
		if got := tr.snapshot(); got.AffectedOrders != 2 {
			t.Fatalf("got %+v", got)
		}
	})
}
