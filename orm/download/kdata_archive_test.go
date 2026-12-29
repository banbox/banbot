package download

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func TestMaintenanceDownloadCancellationStopsFurtherAPIRequests(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	now := int64(1765008000000)
	start := now - int64(60_000*core.KBatchSize*3)
	exchange := &ormtest.ArchiveTestExchange{AfterAPICall: cancel}
	out := make(chan []*banexg.Kline, 4)
	options := storage.KlineRuntimeOptions{ClockValid: true, NowMS: now}
	if err := fetchApiOHLCVWithOptions(ctx, exchange, "TEST/USDT", "1m", start, now, out, false, options); err == nil || !strings.Contains(err.Error(), context.Canceled.Error()) {
		t.Fatalf("fetch did not return cancellation: %v", err)
	}
	if len(exchange.ApiCalls) != 1 || len(out) != 0 {
		t.Fatalf("requests: %d, output batches: %d", len(exchange.ApiCalls), len(out))
	}
	options.DownloadContext = ctx
	if _, err := downOHLCV2DBRangeWithOptions(nil, exchange, nil, "1m", start, now, 0, nil, false, options); err == nil || !strings.Contains(err.Error(), context.Canceled.Error()) {
		t.Fatalf("cancelled download entered storage: %v", err)
	}
}

func TestFetchApiOHLCVUsesVisionBeforeTwoDayCutover(t *testing.T) {
	now := btime.UTCStamp()
	options := storage.KlineRuntimeOptions{ClockValid: true, NowMS: now}
	startMS := now - int64(72*60*60*1000)
	endMS := now - int64(60*60*1000)
	exchange := &ormtest.ArchiveTestExchange{InfoX: &banexg.ExgInfo{ID: "test", MarketType: banexg.MarketSpot}}
	out := make(chan []*banexg.Kline, 8)
	if err := FetchApiOHLCVWithOptions(context.Background(), exchange, "TEST/USDT", "1m", startMS, endMS, out, options); err != nil {
		t.Fatal(err)
	}
	if len(exchange.ArchiveCalls) != 1 {
		t.Fatalf("archive calls = %#v, want one", exchange.ArchiveCalls)
	}
	archiveCall := exchange.ArchiveCalls[0]
	if archiveCall.StartMS != startMS || archiveCall.EndMS <= startMS || archiveCall.EndMS >= endMS {
		t.Fatalf("archive range = %#v, want [%d,%d) split before recent range", archiveCall, startMS, endMS)
	}
	// the archive's missing bars are asked first (it holds one bar only), then the recent range past its end
	if n := len(exchange.ApiCalls); n < 2 || exchange.ApiCalls[n-1].StartMS < archiveCall.EndMS {
		t.Fatalf("api calls = %#v, want the last past the archive end", exchange.ApiCalls)
	}
	if len(out) < 2 {
		t.Fatalf("received %d batches, want archive and API batches", len(out))
	}
}

func TestFetchApiOHLCVSkipsVisionForRecentRange(t *testing.T) {
	now := btime.UTCStamp()
	options := storage.KlineRuntimeOptions{ClockValid: true, NowMS: now}
	startMS := now - int64(60*60*1000)
	endMS := now
	exchange := &ormtest.ArchiveTestExchange{InfoX: &banexg.ExgInfo{ID: "test", MarketType: banexg.MarketSpot}}
	out := make(chan []*banexg.Kline, 8)
	if err := FetchApiOHLCVWithOptions(context.Background(), exchange, "TEST/USDT", "1m", startMS, endMS, out, options); err != nil {
		t.Fatal(err)
	}
	if len(exchange.ArchiveCalls) != 0 || len(exchange.ApiCalls) == 0 {
		t.Fatalf("archive calls = %#v, api calls = %#v; want API only", exchange.ArchiveCalls, exchange.ApiCalls)
	}
}

func TestFetchApiOHLCVCanDisableArchive(t *testing.T) {
	now := btime.UTCStamp()
	options := storage.KlineRuntimeOptions{ClockValid: true, NowMS: now}
	startMS := now - int64(72*60*60*1000)
	endMS := now - int64(60*60*1000)
	exchange := &ormtest.ArchiveTestExchange{InfoX: &banexg.ExgInfo{ID: "test", MarketType: banexg.MarketSpot}}
	out := make(chan []*banexg.Kline, 8)
	if err := fetchApiOHLCVWithOptions(context.Background(), exchange, "TEST/USDT", "1h", startMS, endMS, out, false, options); err != nil {
		t.Fatal(err)
	}
	if len(exchange.ArchiveCalls) != 0 || len(exchange.ApiCalls) == 0 {
		t.Fatalf("archive calls = %#v, api calls = %#v; want API only", exchange.ArchiveCalls, exchange.ApiCalls)
	}
}

func TestArchivePolicyUsesRequestedTimeframe(t *testing.T) {
	tests := []struct {
		timeframe string
		want      bool
	}{
		{timeframe: "1m", want: true},
		{timeframe: "1h", want: true},
		{timeframe: "3h", want: true},
		{timeframe: "4h", want: false},
		{timeframe: "1d", want: false},
	}
	for _, test := range tests {
		if got := shouldUseOHLCVArchive(test.timeframe); got != test.want {
			t.Errorf("shouldUseOHLCVArchive(%q) = %v, want %v", test.timeframe, got, test.want)
		}
	}
}

func TestSendKlineBatchesSplitsArchiveResults(t *testing.T) {
	data := []*banexg.Kline{{Time: 1}, {Time: 2}, {Time: 3}, {Time: 4}, {Time: 5}}
	out := make(chan []*banexg.Kline, 3)
	if !sendKlineBatches(context.Background(), out, data, 2) {
		t.Fatal("sendKlineBatches returned false")
	}
	var got []*banexg.Kline
	for i := 0; i < 3; i++ {
		got = append(got, (<-out)...)
	}
	if len(got) != len(data) {
		t.Fatalf("received %d klines, want %d", len(got), len(data))
	}
	for i, kline := range got {
		if kline != data[i] {
			t.Fatalf("kline %d = %#v, want %#v", i, kline, data[i])
		}
	}
}

type gappyArchive struct {
	ormtest.ArchiveTestExchange
	bars []*banexg.Kline
}

func (e *gappyArchive) FetchOHLCVArchive(context.Context, string, string, int64, int64) ([]*banexg.Kline, bool, *errs.Error) {
	return e.bars, true, nil
}

// Long gaps of the archive, and a window it has no bar of, are asked from the venue API.
func TestFetchArchiveGapsFallBackToAPI(t *testing.T) {
	const hour = int64(3600_000)
	start := int64(1_700_000_000_000) / hour * hour
	options := storage.KlineRuntimeOptions{ClockValid: true, NowMS: start + 24*30*hour}
	end := start + 10*hour
	for _, c := range []struct {
		name string
		bars []*banexg.Kline
		want int64
	}{
		{"interior gap", []*banexg.Kline{{Time: start}, {Time: start + 60_000}, {Time: start + 5*hour}}, start + 120_000},
		{"no bar at all", nil, start},
	} {
		exchange := &gappyArchive{ArchiveTestExchange: ormtest.ArchiveTestExchange{InfoX: &banexg.ExgInfo{ID: "test"}}, bars: c.bars}
		out := make(chan []*banexg.Kline, 100)
		if err := FetchApiOHLCVWithOptions(context.Background(), exchange, "TEST/USDT", "1m", start, end, out, options); err != nil {
			t.Fatal(err)
		}
		if len(exchange.ApiCalls) == 0 || exchange.ApiCalls[0].StartMS != c.want {
			t.Fatalf("%s: api calls = %#v, want the first at %d", c.name, exchange.ApiCalls, c.want)
		}
	}
}

// failingGapAPI serves an archive but no API bar, like a delisted contract.
type failingGapAPI struct{ gappyArchive }

func (e *failingGapAPI) FetchOHLCV(string, string, int64, int, map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	return nil, errs.NewMsg(core.ErrRunTime, "symbol delisted")
}

// A failed request for an archive gap does not fail the download: the archived bars are delivered.
func TestFetchArchiveGapApiFailureKeepsArchive(t *testing.T) {
	const hour = int64(3600_000)
	start := int64(1_700_000_000_000) / hour * hour
	options := storage.KlineRuntimeOptions{ClockValid: true, NowMS: start + 24*30*hour}
	exchange := &failingGapAPI{gappyArchive{ArchiveTestExchange: ormtest.ArchiveTestExchange{InfoX: &banexg.ExgInfo{ID: "test"}},
		bars: []*banexg.Kline{{Time: start}, {Time: start + 5*hour}}}}
	out := make(chan []*banexg.Kline, 100)
	if err := FetchApiOHLCVWithOptions(context.Background(), exchange, "TEST/USDT", "1m", start, start+10*hour, out, options); err != nil {
		t.Fatal(err)
	}
	close(out)
	num := 0
	for batch := range out {
		num += len(batch)
	}
	if num != 2 {
		t.Fatalf("delivered %d bars, want the archive's 2", num)
	}
}

// shortGapAPI fails after delivering the first page of a gap.
type shortGapAPI struct {
	gappyArchive
	calls int
}

func (e *shortGapAPI) FetchOHLCV(_, _ string, since int64, _ int, _ map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	e.calls++
	if e.calls > 1 {
		return nil, errs.NewMsg(core.ErrRunTime, "page failed")
	}
	// one bar of the gap after one before it, which the archive already delivered
	return []*banexg.Kline{{Time: since - 60_000}, {Time: since}}, nil
}

// Every missing bar of the archive is asked from the API, however short the gap; what a failed request leaves out
// is reported as unfetched, and bars outside the gap are not sent twice.
func TestFetchArchiveShortGapsAskedAndFailuresReported(t *testing.T) {
	const m = int64(60_000)
	start := int64(1_700_000_000_000) / 3_600_000 * 3_600_000
	options := storage.KlineRuntimeOptions{ClockValid: true, NowMS: start + 24*30*3_600_000}
	// minute 1 to 3 are missing between the archived bars, the rest of the archive is complete
	var bars []*banexg.Kline
	for _, i := range []int64{0, 3, 4, 5} {
		bars = append(bars, &banexg.Kline{Time: start + i*m})
	}
	exchange := &shortGapAPI{gappyArchive: gappyArchive{ArchiveTestExchange: ormtest.ArchiveTestExchange{
		InfoX: &banexg.ExgInfo{ID: "test"}}, bars: bars}}
	out := make(chan []*banexg.Kline, 100)
	var unfetched []orm.MSRange
	err := fetchApiOHLCVWithMarketOptions(context.Background(), exchange, "TEST/USDT", "", "1m", start, start+6*m, out, true,
		options, nil, func(r orm.MSRange) { unfetched = append(unfetched, r) }, nil)
	if err != nil {
		t.Fatal(err)
	}
	close(out)
	seen := map[int64]int{}
	for batch := range out {
		for _, k := range batch {
			seen[(k.Time-start)/m]++
		}
	}
	if want := map[int64]int{0: 1, 1: 1, 3: 1, 4: 1, 5: 1}; !reflect.DeepEqual(seen, want) {
		t.Fatalf("delivered = %v", seen)
	}
	if want := []orm.MSRange{{Start: start + 2*m, Stop: start + 3*m}}; !reflect.DeepEqual(unfetched, want) {
		t.Fatalf("unfetched = %v, want %v", unfetched, want)
	}
}
