package download

import (
	"context"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
)

const dayMS = int64(24 * 60 * 60 * 1000)

// A backtest's clock stands at the replayed moment; the bars it is about to replay are still downloaded from the venue.
func TestBacktestDownloadsBarsAheadOfReplayClock(t *testing.T) {
	start := (btime.UTCStamp()/dayMS - 80) * dayMS
	end := start + 31*dayMS
	exchange := &ormtest.ArchiveTestExchange{InfoX: &banexg.ExgInfo{ID: "test", MarketType: banexg.MarketSpot}}
	options := storage.KlineRuntimeOptions{ClockValid: true, NowMS: start, Backtest: true}
	out := make(chan []*banexg.Kline, 100)
	if err := FetchApiOHLCVWithOptions(context.Background(), exchange, "TEST/USDT", "1h", start, end, out, options); err != nil {
		t.Fatal(err)
	}
	if len(exchange.ArchiveCalls) != 1 || exchange.ArchiveCalls[0].StartMS != start || exchange.ArchiveCalls[0].EndMS != end {
		t.Fatalf("archive calls = %#v, want [%d,%d)", exchange.ArchiveCalls, start, end)
	}
}

// What the venue can not have yet is not recorded as downloaded: it would be read as "no data" for ever.
func TestDownloadDoesNotRecordFutureRangeAsCovered(t *testing.T) {
	now := btime.UTCStamp()
	hour := dayMS / 24
	exchange := &ormtest.ArchiveTestExchange{InfoX: &banexg.ExgInfo{ID: "test", MarketType: banexg.MarketSpot}}
	run := &downloadRun{exchange: exchange, exs: &orm.Instrument{Symbol: "TEST/USDT"}, sess: &storage.Queries{}, timeFrame: "1h",
		options: storage.KlineRuntimeOptions{ClockValid: true, NowMS: now}}
	jobs := make(chan *core.DownRange, 2)
	jobs <- &core.DownRange{Start: now - 3*hour, End: now + 48*hour}
	jobs <- &core.DownRange{Start: now + 72*hour, End: now + 96*hour}
	close(jobs)
	p := &pipeline{run: run, ctx: context.Background(), cancel: func() {}}
	p.download(jobs, make(chan []*banexg.Kline, 100), "")
	if p.outErr != nil {
		t.Fatal(p.outErr)
	}
	closed := now / hour * hour
	if len(p.res.succDown) != 1 || p.res.succDown[0].Stop != closed {
		t.Fatalf("recorded = %+v, want one range ending at %d", p.res.succDown, closed)
	}
}

// With downloads over the network disabled the venue is never asked, so nothing is recorded as answered: not by the
// fetch pipeline, and not by the download entry, which stops before it touches the database.
func TestNetDisabledDownloadRecordsNoCoverage(t *testing.T) {
	now := btime.UTCStamp()
	start := (now/dayMS - 10) * dayMS
	exchange := &ormtest.ArchiveTestExchange{InfoX: &banexg.ExgInfo{ID: "test", MarketType: banexg.MarketSpot}}
	options := storage.KlineRuntimeOptions{ClockValid: true, NowMS: now, NetDisable: true}
	exs := &orm.Instrument{Symbol: "TEST/USDT"}
	run := &downloadRun{exchange: exchange, exs: exs, sess: &storage.Queries{}, timeFrame: "1h", options: options}
	jobs := make(chan *core.DownRange, 1)
	jobs <- &core.DownRange{Start: start, End: start + dayMS}
	close(jobs)
	p := &pipeline{run: run, ctx: context.Background(), cancel: func() {}}
	p.download(jobs, make(chan []*banexg.Kline, 1), "")
	if p.outErr != nil {
		t.Fatal(p.outErr)
	}
	if len(p.res.succDown) != 0 {
		t.Fatalf("recorded = %+v without asking the venue", p.res.succDown)
	}
	saved, err := downOHLCV2DBRangeWithOptions(&storage.Queries{}, exchange, exs, "1h", start, start+dayMS, 0, nil, false, options)
	if err != nil || saved != 0 || len(exchange.ArchiveCalls) != 0 {
		t.Fatalf("saved=%d err=%v calls=%d", saved, err, len(exchange.ArchiveCalls))
	}
}
