package venue

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/ledger"
)

// BenchmarkStoreReadWrite is BenchmarkStoreFill/SQLite with concurrent snapshot readers (dashboard, report
// and recovery reads): the cost of one committed fill while 2 goroutines read the account snapshot every
// 250us, and the reads they complete per fill. Reads that share the writer's mutex or connection stall it.
func BenchmarkStoreReadWrite(b *testing.B) {
	store, orderID, _ := benchmarkStoreSteps(b, "SQLite", int64(b.N)+1)
	ctx := context.Background()
	price, fee := intentPrice("100"), intentPrice("0.01")
	reports := make([]ledger.FillReport, b.N)
	for n := range reports {
		reports[n] = ledger.FillReport{EventID: fmt.Sprintf("fill-%09d", n), OrderID: orderID, Steps: 1, Price: price, Cost: intentPrice("10"), Fee: fee, AtMS: 20}
	}
	var reads atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := store.Snapshot(ctx); err != nil {
					return
				}
				reads.Add(1)
				time.Sleep(250 * time.Microsecond)
			}
		}()
	}
	b.ReportAllocs()
	b.ResetTimer()
	for n := range b.N {
		if applied, err := store.ApplyFill(ctx, reports[n]); err != nil || !applied {
			b.Fatal(applied, err)
		}
	}
	b.StopTimer()
	close(stop)
	wg.Wait()
	b.ReportMetric(float64(reads.Load())/float64(b.N), "reads/fill")
}
