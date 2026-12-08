package data

import (
	"context"
	"sync"
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func TestKlineLoopWaitAlignsToMinuteClose(t *testing.T) {
	const minute = int64(60000)
	base := int64(1789232880000) // a minute boundary
	cases := []struct {
		name   string
		offset int64
		want   int64
	}{
		{"spider started late in the minute", 50000, 12000},
		{"round finished shortly after the lag", 5000, 57000},
		{"exactly at the lag waits a full minute", klineLoopLagMS, minute},
		{"just before the boundary", 59999, 2001},
		{"boundary passed but lag not reached", 500, 1500},
	}
	for _, tc := range cases {
		got := klineLoopWaitMS(base+tc.offset, minute)
		if got != tc.want {
			t.Fatalf("%s: wait %d ms, want %d", tc.name, got, tc.want)
		}
		if next := (base + tc.offset + got) % minute; next != klineLoopLagMS {
			t.Fatalf("%s: next round at offset %d ms, want %d", tc.name, next, klineLoopLagMS)
		}
	}
}

func TestKlineLoopLimitCoversMissingBars(t *testing.T) {
	const minute = int64(60000)
	now := int64(1789232880000) + klineLoopLagMS
	closed := now - klineLoopLagMS // start of the unfinished bar
	cases := []struct {
		name     string
		expectMS int64
		want     int
	}{
		{"one closed bar missing", closed - minute, 3},
		{"already up to date", closed, 2},
		{"state ahead of the clock", closed + minute, 2},
		{"ten bars behind", closed - 10*minute, 12},
		{"largest explicit page", closed - int64(klineLoopMaxLimit-2)*minute, klineLoopMaxLimit},
		{"long gap falls back to the exchange default page", closed - int64(klineLoopMaxLimit-1)*minute, 0},
	}
	for _, tc := range cases {
		got := klineLoopLimit(now, tc.expectMS, minute)
		if got != tc.want {
			t.Fatalf("%s: limit %d, want %d", tc.name, got, tc.want)
		}
		if missing := int((closed - tc.expectMS) / minute); got != 0 && got < missing+1 {
			t.Fatalf("%s: limit %d cannot cover %d closed bars plus the unfinished one", tc.name, got, missing)
		}
	}
}

type klineLimitExchange struct {
	banexg.BanExchange
	mu     sync.Mutex
	limits map[string]int
}

func (e *klineLimitExchange) FetchOHLCV(symbol, _ string, _ int64, limit int, _ map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	e.mu.Lock()
	e.limits[symbol] = limit
	e.mu.Unlock()
	return nil, nil
}

func TestFetchLoopKlinesRequestsOnlyMissingBars(t *testing.T) {
	const minute = int64(60000)
	exchange := &klineLimitExchange{limits: map[string]int{}}
	deps := testSpiderDeps()
	now := deps.utcStamp()
	miner := &Miner{
		spider:    &LiveSpider{ctx: context.Background()},
		deps:      deps,
		exchange:  exchange,
		KLineApis: NewPairSubs(),
		klineStates: map[string]*KLineState{
			"BTC/USDT": {Sid: 1, ExpectMS: now - now%minute - minute},
			"ETH/USDT": {Sid: 2, ExpectMS: now - now%minute - 1000*minute},
		},
	}
	miner.KLineApis.GetNewSubs([]string{"BTC/USDT", "ETH/USDT"})
	if !miner.fetchLoopKlines(minute, "1m", "ohlcv_test_spot_") {
		t.Fatal("loop reported a stopped spider")
	}
	// 4 only when the wall clock crosses a minute between the two reads
	if got := exchange.limits["BTC/USDT"]; got != 3 && got != 4 {
		t.Fatalf("up-to-date pair requested limit %d, want 3", got)
	}
	if got, ok := exchange.limits["ETH/USDT"]; !ok || got != 0 {
		t.Fatalf("long-gap pair requested limit %d (called=%v), want exchange default 0", got, ok)
	}
}
