package signal

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg"
)

type fakeLocal struct {
	rows  []map[string]any
	err   error
	calls atomic.Int32
}

func (f *fakeLocal) Series(context.Context, script.SeriesReq) (*script.SeriesResult, error) {
	f.calls.Add(1)
	if f.err != nil {
		return nil, f.err
	}
	return &script.SeriesResult{Rows: f.rows}, nil
}
func (f *fakeLocal) Symbols(context.Context, script.SymbolsReq) ([]script.SymbolInfo, error) {
	return nil, nil
}
func (f *fakeLocal) RankByVolume(context.Context, script.RankReq) ([]script.RankRow, error) {
	return nil, nil
}

func TestScriptBarReaderLocalFirstThenRestOncePerBar(t *testing.T) {
	const open = int64(1_700_000_000_000 - 1_700_000_000_000%3600_000)
	local := &fakeLocal{err: &script.ScriptError{Kind: "data_missing"}}
	var restCalls atomic.Int32
	rest := func(_ context.Context, pair, tf string, start, end int64) ([]*banexg.Kline, error) {
		restCalls.Add(1)
		return []*banexg.Kline{{Time: open - 3600_000, Close: 1}, {Time: open, Close: 2}}, nil
	}
	now := time.Unix(1000, 0)
	r := newBarReader(func() script.DataReader { return local }, rest)
	r.now = func() time.Time { return now }
	r.fetchAfter = 5 * time.Second

	if _, err := r.ClosedBars(context.Background(), "BTC/USDT", "1h", open, 2); err == nil {
		t.Fatal("expected not ready")
	}
	if restCalls.Load() != 0 {
		t.Fatal("must wait for the spider before using REST")
	}
	now = now.Add(6 * time.Second)
	rows, err := r.ClosedBars(context.Background(), "BTC/USDT", "1h", open, 2)
	if err != nil || len(rows) != 2 || rows[1]["close"] != 2.0 || rows[1]["time"] != open {
		t.Fatalf("rows=%v err=%v", rows, err)
	}
	if _, err = r.ClosedBars(context.Background(), "BTC/USDT", "1h", open, 2); err == nil {
		t.Fatal("REST must be attempted once per bar")
	}
	if restCalls.Load() != 1 {
		t.Fatalf("rest calls=%d", restCalls.Load())
	}

	// local data present: no REST at all, and bookkeeping is cleared
	local.err, local.rows = nil, []map[string]any{{"time": open, "close": 3.0}}
	rows, err = r.ClosedBars(context.Background(), "ETH/USDT", "1h", open, 1)
	if err != nil || rows[0]["close"] != 3.0 || restCalls.Load() != 1 {
		t.Fatalf("rows=%v err=%v rest=%d", rows, err, restCalls.Load())
	}
	// stale local data (older bar) is not "ready"
	local.rows = []map[string]any{{"time": open - 3600_000, "close": 3.0}}
	if _, err = r.ClosedBars(context.Background(), "SOL/USDT", "1h", open, 1); err == nil {
		t.Fatal("older bar must not satisfy the trigger")
	}
}
