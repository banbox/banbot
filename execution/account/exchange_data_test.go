package account

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
)

type countingReader struct{ calls, inFlight, peak atomic.Int32 }

func (r *countingReader) ReadExchangeData(context.Context, core.ExchangeDataRequest) (json.RawMessage, error) {
	n := r.inFlight.Add(1)
	r.peak.Store(max(r.peak.Load(), n))
	time.Sleep(5 * time.Millisecond)
	r.inFlight.Add(-1)
	r.calls.Add(1)
	return json.RawMessage(`[]`), nil
}

// Repeated and concurrent dashboard reads do not multiply requests against the trading session's quota.
func TestExchangeReadsAreSerializedAndCached(t *testing.T) {
	var reads exchangeReads
	reader := &countingReader{}
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// NowMS differs on every call of the dashboard
			if _, err := reads.do(context.Background(), reader, core.ExchangeDataRequest{Kind: core.ExchangeDataOrders, Symbol: "X", NowMS: int64(i)}); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if reader.calls.Load() != 1 || reader.peak.Load() != 1 {
		t.Fatalf("calls %d peak %d", reader.calls.Load(), reader.peak.Load())
	}
	for range 2 { // downloads are never served from memory
		if _, err := reads.do(context.Background(), reader, core.ExchangeDataRequest{Kind: core.ExchangeDataDownloadStatus, DownloadID: "1"}); err != nil {
			t.Fatal(err)
		}
	}
	if reader.calls.Load() != 3 {
		t.Fatalf("calls %d", reader.calls.Load())
	}
}
