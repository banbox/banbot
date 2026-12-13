package strat

import (
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
)

func TestTradeStratDatedOutputUsesRuntimeClockLocation(t *testing.T) {
	clock := btime.NewClockState(true, time.FixedZone("test", -8*60*60))
	clock.SetTimeMS(time.Date(2024, 1, 1, 0, 30, 0, 0, time.UTC).UnixMilli())
	stgy := &TradeStrat{
		runtimeClock: clock,
	}
	stgy.WriteOutput("filled", true)
	rows := stgy.DrainOutputs()
	if len(rows) != 1 || rows[0] != "2023-12-31 16:30:00 filled" {
		t.Fatalf("strategy output = %q, want runtime-local date", rows)
	}
}

func TestTradeStratOutputSnapshotAndDrain(t *testing.T) {
	stgy := &TradeStrat{}
	stgy.WriteOutput("one", false)
	stgy.WriteOutput("two", false)
	if got := stgy.SnapshotOutputs(false); len(got) != 2 {
		t.Fatalf("snapshot len = %d, want 2", len(got))
	}
	if got := stgy.DrainOutputs(); len(got) != 2 {
		t.Fatalf("drain len = %d, want 2", len(got))
	}
	if got := stgy.DrainOutputs(); len(got) != 0 {
		t.Fatalf("second drain len = %d, want 0", len(got))
	}
}

func TestTradeStratOutputDrainConcurrentWithWrites(t *testing.T) {
	stgy := &TradeStrat{}
	const writers = 4
	const linesPerWriter = 250
	var wg sync.WaitGroup
	for writer := 0; writer < writers; writer++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < linesPerWriter; i++ {
				stgy.WriteOutput("line", false)
			}
		}()
	}
	drained := make(chan int, 1)
	go func() {
		count := 0
		for {
			rows := stgy.DrainOutputs()
			count += len(rows)
			if count >= writers*linesPerWriter {
				drained <- count
				return
			}
		}
	}()
	wg.Wait()
	count := <-drained
	if count != writers*linesPerWriter {
		t.Fatalf("drained %d lines, want %d", count, writers*linesPerWriter)
	}
}
