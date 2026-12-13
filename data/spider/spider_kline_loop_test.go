package spider

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/orm"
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
	now := deps.UTCStamp()
	miner := &Miner{
		spider:    &LiveSpider{ctx: context.Background()},
		Deps:      deps,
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

// sessionLoopExchange returns the closed 1m bars of [since, now) that its calendar expects, plus the unfinished
// one, and counts the requests per symbol.
type sessionLoopExchange struct {
	banexg.BanExchange
	mu    sync.Mutex
	cal   *calendar.Calendar
	now   int64
	calls map[string]int
}

func (e *sessionLoopExchange) FetchOHLCV(symbol, _ string, since int64, _ int, _ map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls[symbol]++
	var bars []*banexg.Kline
	const minute = int64(60000)
	for label := e.cal.Bind(minute).First(since); label <= e.now; label = e.cal.Bind(minute).Next(label) {
		if !e.cal.IsOpenAt(label) {
			break
		}
		bars = append(bars, &banexg.Kline{Time: label, Open: 1, High: 1, Low: 1, Close: 1, Volume: 1})
	}
	return bars, nil
}

func testLoopMS(t *testing.T, tz, text string) int64 {
	t.Helper()
	loc, err := time.LoadLocation(tz)
	if err != nil {
		t.Fatal(err)
	}
	at, err := time.ParseInLocation("2006-01-02 15:04:05", text, loc)
	if err != nil {
		t.Fatal(err)
	}
	return at.UnixMilli()
}

// The 1m polling loop asks the exchange only while the instrument's calendar expects a closed bar: not before
// the open, not in the lunch break once the last morning bar is stored, not after the close, on a weekend, on a
// holiday or in the afternoon of a half day. A round-the-clock instrument is polled in every round.
func TestKlineLoopIdlesOutsideSessions(t *testing.T) {
	const minute = int64(60000)
	const tz = "Asia/Shanghai"
	days, err := calendar.ExpandTemplates(calendar.TemplateSpec{
		TZ: tz, From: 20240301, To: 20240331, Holidays: []int32{20240312},
		EarlyClose: map[int32]int{20240313: 11*60 + 30},
		Sessions: []calendar.Template{
			{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
			{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cal, err := calendar.New(days, tz, &calendar.Options{From: 20240301, To: 20240331})
	if err != nil {
		t.Fatal(err)
	}
	deps := testSpiderDeps()
	deps.Symbols.Calendars().Set("TEST.SH", cal)
	deps.Symbols.Cache(&orm.Instrument{ID: 1, Scope: "test", Kind: orm.KindSpot, Symbol: "600000", CalendarID: "TEST.SH"})
	deps.Symbols.Cache(&orm.Instrument{ID: 2, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT"})
	exchange := &sessionLoopExchange{cal: cal, calls: map[string]int{}}
	at := func(text string) int64 { return testLoopMS(t, tz, text) }
	miner := &Miner{
		spider:    &LiveSpider{ctx: context.Background(), sidMap: map[int32]*SaveSeries{}, writeQ: make(chan *SaveSeries, 1024)},
		Deps:      deps,
		exchange:  exchange,
		KLineApis: NewPairSubs(),
		klineStates: map[string]*KLineState{
			"600000":   {Sid: 1, ExpectMS: at("2024-03-08 08:00:00")}, // subscribed on Friday before the open
			"BTC/USDT": {Sid: 2, ExpectMS: at("2024-03-08 08:00:00")},
		},
	}
	miner.KLineApis.GetNewSubs([]string{"600000", "BTC/USDT"})
	round := func(text string) (session, crypto int) {
		t.Helper()
		now := at(text)
		exchange.mu.Lock()
		exchange.now = now
		before, beforeCrypto := exchange.calls["600000"], exchange.calls["BTC/USDT"]
		exchange.mu.Unlock()
		if !miner.fetchLoopKlinesAt(now, minute, "1m", "ohlcv_test_spot_") {
			t.Fatal("loop reported a stopped spider")
		}
		// drain the write queue like the consumer does
		for len(miner.spider.writeQ) > 0 {
			job := <-miner.spider.writeQ
			miner.spider.sidMu.Lock()
			delete(miner.spider.sidMap, job.Sid)
			miner.spider.sidMu.Unlock()
		}
		exchange.mu.Lock()
		defer exchange.mu.Unlock()
		return exchange.calls["600000"] - before, exchange.calls["BTC/USDT"] - beforeCrypto
	}
	steps := []struct {
		at   string
		want int
		why  string
	}{
		{"2024-03-08 08:00:02", 0, "before the open"},
		{"2024-03-08 09:30:02", 0, "the first bar is not closed yet"},
		{"2024-03-08 09:31:02", 1, "first closed bar"},
		{"2024-03-08 09:32:02", 1, "in session"},
		{"2024-03-08 11:30:02", 1, "the last morning bar closed at the break"},
		{"2024-03-08 11:31:02", 0, "lunch break"},
		{"2024-03-08 12:59:02", 0, "lunch break"},
		{"2024-03-08 13:00:02", 0, "first afternoon bar not closed"},
		{"2024-03-08 13:01:02", 1, "afternoon"},
		{"2024-03-08 15:00:02", 1, "the last bar closed at the close"},
		{"2024-03-08 15:01:02", 0, "after the close"},
		{"2024-03-08 23:00:02", 0, "night"},
		{"2024-03-09 10:00:02", 0, "Saturday"},
		{"2024-03-10 14:00:02", 0, "Sunday"},
		{"2024-03-11 09:30:02", 0, "Monday open, no closed bar"},
		{"2024-03-11 09:31:02", 1, "Monday"},
		{"2024-03-11 15:00:02", 1, "Monday close"},
		{"2024-03-12 10:00:02", 0, "holiday"},
		{"2024-03-13 09:31:02", 1, "half day morning"},
		{"2024-03-13 11:30:02", 1, "half day close"},
		{"2024-03-13 13:30:02", 0, "afternoon of a half day"},
		{"2024-03-14 09:31:02", 1, "next full day"},
	}
	for _, step := range steps {
		session, crypto := round(step.at)
		if session != step.want {
			t.Fatalf("%s (%s): %d requests for the session instrument, want %d", step.at, step.why, session, step.want)
		}
		if crypto != 1 {
			t.Fatalf("%s: %d requests for the round-the-clock instrument, want 1", step.at, crypto)
		}
	}
	// The next expected bar skips the closed time, and the request is sized by trading bars only.
	if got := miner.klineStates["600000"].ExpectMS; got != at("2024-03-14 09:31:00") {
		t.Fatalf("next expected bar = %d, want 03-14 09:31", got)
	}
	if got := klineLoopLimit(at("2024-03-11 09:32:02"), at("2024-03-08 14:59:00"), minute, cal); got != 6 {
		// Friday 14:59, Monday 09:30, 09:31 and the unfinished 09:32, plus the same margin of 2 as around the
		// clock; the weekend adds nothing.
		t.Fatalf("limit across a weekend = %d, want 6", got)
	}
	if !klineLoopDue(nil, 0, 0, minute) || !klineLoopDue(calendar.FullDay, 0, 0, minute) {
		t.Fatal("a round-the-clock instrument is always due")
	}
}
