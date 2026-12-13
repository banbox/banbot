package download

import (
	"context"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// TestRealDBQuestBarEnrichGap / TestRealDBTimescaleBarEnrichGap run the best-effort enrichment of the download
// path end to end on a real server (see realdb_integration_test.go for the environment): a download whose
// reference request fails stores every bar and records the enrichment gap; a second failing download keeps it;
// the first download that reaches the venue again (the bar range is already covered) writes the columns onto
// the stored bars of every stored timeframe and clears the gap. Rows are written under sids unique to the run.
func TestRealDBQuestBarEnrichGap(t *testing.T) {
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBBarEnrichGap(t, storage)
}

func TestRealDBTimescaleBarEnrichGap(t *testing.T) {
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescaledb")
	realDBBarEnrichGap(t, storage)
}

func realDBBarEnrichGap(t *testing.T, storage *ormStorage.Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()
	quest := storage.IsQuestDB()
	var enrichWarnings []string
	warnings := &enrichWarnings
	ormStorage.Attached[series.BarEnrichHooks](storage).Warn = func(msg string, _ ...zap.Field) { enrichWarnings = append(enrichWarnings, msg) }

	const tz = "Asia/Shanghai"
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	run := ormtest.RealDBRunID()
	base := int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
	catalog := ormCatalog.NewCatalog()
	stockCal := ormtest.TestAShareCalendar(t, 20240101, 20241231)
	stock := catalogtest.TestBindCalendar(catalog, &orm.Instrument{ID: base, Scope: "XP81", Asset: banexg.AssetStock, Kind: orm.KindSpot,
		Symbol: "P81" + run + ".SH", Base: "P81", Quote: "CNY"}, "XP81S"+run, stockCal)
	futureCal := ormtest.EnrichFutureCalendar(t)
	future := catalogtest.TestBindCalendar(catalog, &orm.Instrument{ID: base + 1, Scope: "XP81", Asset: banexg.AssetFuture, Kind: orm.KindFuture,
		Symbol: "P81" + run + "2410", Base: "P81", Quote: "CNY", Settle: "CNY"}, "XP81F"+run, futureCal)
	nowMS := at("2024-06-08 12:00") // a Saturday: no forming bar
	options := ormStorage.NewKlineRuntimeOptions(nil, nil, nowMS, storage)
	sess := ormCatalog.On(q).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options).
		WithExchange(&ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: "p81"}})
	download := func(venue *ormtest.RealDBGapVenue, ins *orm.Instrument, tf string, startMS, endMS int64) int {
		t.Helper()
		num, err := downOHLCV2DBRangeWithOptions(sess, venue, ins, tf, startMS, endMS, 0, nil, false, options)
		if err != nil {
			t.Fatalf("download %s %s: %v", ins.Symbol, tf, err)
		}
		return num
	}
	read := func(ins *orm.Instrument, tf string, startMS, endMS int64, want int) []*orm.DataSeries {
		t.Helper()
		var rows []*orm.DataSeries
		var err *errs.Error
		deadline := time.Now().Add(30 * time.Second)
		for {
			rows, err = series.On(sess).Read(context.Background(), series.ReadRequest{Ins: ins, TimeFrame: tf, Fields: ins.BarFamily().FieldNames(), StartMS: startMS, EndMS: endMS, Limit: 0, WithUnfinished: false})
			if err == nil && len(rows) == want {
				return rows
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s bars of %s: read %d, want %d, err=%v", tf, ins.Symbol, len(rows), want, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	gapsOf := func(ins *orm.Instrument, tf, kind string) []orm.MSRange {
		t.Helper()
		gaps, err := series.On(sess).BarEnrichGapsOf(ctx, ins.ID, tf, kind)
		if err != nil {
			t.Fatal(err)
		}
		return gaps
	}
	persisted := func(ins *orm.Instrument, tf, kind string, span orm.MSRange, pending bool) {
		t.Helper()
		if !quest {
			return
		}
		// The persisted records, not this process's overlay, are what another process reads.
		ormtest.RealDBEventually(t, "the persisted "+tf+" gap state of "+ins.Symbol, func() bool {
			isPending, isClear, err := series.QuestBarEnrichGapState(ctx, sess, ins.ID, tf, kind, span.Start, span.Stop)
			return err == nil && (pending && isPending || !pending && isClear)
		})
	}

	// ---- stock: price limits on every bar of the trading day, on every stored timeframe ----
	start, end := at("2024-06-06 09:30"), at("2024-06-07 15:00")
	bars := ormtest.TestCalBars(stockCal, ormtest.TestMinMS, start, end)
	if len(bars) != 480 {
		t.Fatalf("%d source bars", len(bars))
	}
	closes := map[int64]float64{}
	for _, bar := range bars {
		bar.Quote = 70
		closes[bar.Time] = bar.Close
	}
	venue := &ormtest.RealDBGapVenue{InfoX: &banexg.ExgInfo{ID: "p81"}, Bars: map[string][]*banexg.Kline{"1m": bars}}
	venue.Limits = []*banexg.PriceLimit{
		{Time: at("2024-06-06 00:00"), Upper: 11, Lower: 9, PrevClose: 10},
		{Time: at("2024-06-07 00:00"), Upper: 12, Lower: 10, PrevClose: 11},
	}
	venue.LimitErr = errs.NewMsg(errs.CodeNetFail, "limits down")
	limitNames := []string{orm.FieldLimitUp, orm.FieldLimitDown, orm.FieldPreClose}
	wantLimits := func(timeMS int64) []float64 {
		if timeMS < at("2024-06-07 00:00") {
			return []float64{11, 9, 10}
		}
		return []float64{12, 10, 11}
	}
	checkStock := func(tf string, want int, filled bool) {
		t.Helper()
		var rows []*orm.DataSeries
		ormtest.RealDBEventually(t, "the limit columns of the "+tf+" bars", func() bool {
			rows = read(stock, tf, start, end, want)
			for _, row := range rows {
				for i, name := range limitNames {
					val, present := row.Values[name]
					if !present {
						t.Fatalf("%s bar %d lacks the key %s (NULL must be a present nil)", tf, row.TimeMS, name)
					}
					if filled != (val != nil) || filled && !ormtest.RealDBSameValue(val, wantLimits(row.TimeMS)[i]) {
						if !filled {
							t.Fatalf("%s bar %d: %s = %v before any enrichment", tf, row.TimeMS, name, val)
						}
						return false
					}
				}
			}
			return true
		})
		if tf == "1m" {
			for _, row := range rows {
				if !ormtest.RealDBSameValue(row.Values["close"], closes[row.TimeMS]) || !ormtest.RealDBSameValue(row.Values[orm.FieldAmount], 70.0) {
					t.Fatalf("1m bar %d lost its values: %v", row.TimeMS, row.Values)
				}
			}
		}
	}
	derivedTFs := map[string]int{"5m": 96, "15m": 32, "1h": 8}

	// 1. The venue fails: every bar is stored, the gap is recorded, one warning.
	if num := download(venue, stock, "1m", start, end); num != 480 {
		t.Fatalf("a failed enrichment must not lose bars: saved %d", num)
	}
	if len(*warnings) != 1 {
		t.Fatalf("one warning per download, got %v", *warnings)
	}
	checkStock("1m", 480, false)
	wantGap := orm.MSRange{Start: start, Stop: stockCal.Bind(ormtest.TestMinMS).Next(bars[len(bars)-1].Time)}
	if gaps := gapsOf(stock, "1m", orm.BarEnrichLimit); len(gaps) != 1 || gaps[0] != wantGap {
		t.Fatalf("1m gap = %+v, want %+v", gaps, wantGap)
	}
	persisted(stock, "1m", orm.BarEnrichLimit, wantGap, true)
	for tf, want := range derivedTFs {
		checkStock(tf, want, false)
		if gaps := gapsOf(stock, tf, orm.BarEnrichLimit); len(gaps) != 1 || gaps[0].Start != start || gaps[0].Stop < end {
			t.Fatalf("%s gap = %+v", tf, gaps)
		}
	}
	if gaps := gapsOf(stock, "1d", orm.BarEnrichLimit); len(gaps) != 0 {
		t.Fatalf("daily bars are not built from 1m on a session calendar, gap = %+v", gaps)
	}
	// What another process reads: the persisted records alone (QuestDB: without this process's overlay).
	gapTable := series.BarEnrichGapTable(orm.BarEnrichLimit)
	for _, tf := range []string{"1m", "5m", "15m", "1h"} {
		span := gapsOf(stock, tf, orm.BarEnrichLimit)[0]
		persisted(stock, tf, orm.BarEnrichLimit, span, true)
		series.On(sess).DeleteCachedSRanges(stock.ID, gapTable, tf)
		if gaps := gapsOf(stock, tf, orm.BarEnrichLimit); len(gaps) != 1 || gaps[0] != span {
			t.Fatalf("persisted %s gap = %+v, want %+v", tf, gaps, span)
		}
	}
	if tfs, err := series.On(sess).BarEnrichGapTimeframes(ctx, stock.ID, orm.BarEnrichLimit); err != nil || !reflect.DeepEqual(tfs, []string{"1m", "5m", "15m", "1h"}) {
		t.Fatalf("timeframes with a gap = %v, %v", tfs, err)
	}
	if all, err := series.On(sess).BarEnrichGaps(ctx, stock.ID, "1m"); err != nil || len(all) != 1 || all[0] != wantGap {
		t.Fatalf("BarEnrichGaps = %+v, %v", all, err)
	}
	// An aggregated timeframe answers with the gaps of the stored timeframe it is read from.
	if agg, err := series.On(sess).BarEnrichGaps(ctx, stock.ID, "30m"); err != nil || len(agg) != 1 || agg[0].Start != start {
		t.Fatalf("BarEnrichGaps(30m) = %+v, %v", agg, err)
	}
	if has, err := series.On(sess).HasBarEnrichGap(ctx, stock, ""); err != nil || !has {
		t.Fatalf("HasBarEnrichGap = %v, %v", has, err)
	}
	if has, err := series.On(sess).HasBarEnrichGap(ctx, stock, orm.BarEnrichSettle); err != nil || has {
		t.Fatalf("HasBarEnrichGap(settle) on a stock = %v, %v", has, err)
	}

	// 2. The range is covered and the venue still fails: nothing is downloaded, the gap stays, one more warning.
	calls := venue.LimitCalls
	if num := download(venue, stock, "1m", start, end); num != 0 {
		t.Fatalf("a covered range was downloaded again: %d", num)
	}
	if venue.LimitCalls == calls || len(*warnings) != 2 {
		t.Fatalf("the covered download must retry the gap once: calls +%d warnings %v", venue.LimitCalls-calls, *warnings)
	}
	if gaps := gapsOf(stock, "1m", orm.BarEnrichLimit); len(gaps) != 1 || gaps[0] != wantGap {
		t.Fatalf("a second failure must keep the gap: %+v", gaps)
	}
	checkStock("1m", 480, false)

	// 3. The venue is back: the covered download fills every stored timeframe and clears the gaps.
	venue.LimitErr = nil
	if num := download(venue, stock, "1m", start, end); num != 0 {
		t.Fatalf("a covered range was downloaded again: %d", num)
	}
	if len(*warnings) != 2 {
		t.Fatalf("a successful retry must not warn: %v", *warnings)
	}
	checkStock("1m", 480, true)
	for tf, want := range derivedTFs {
		checkStock(tf, want, true)
	}
	for _, tf := range orm.StoredKlineTimeframes() {
		if gaps := gapsOf(stock, tf, orm.BarEnrichLimit); len(gaps) != 0 {
			t.Fatalf("%s gap after the retry: %+v", tf, gaps)
		}
	}
	persisted(stock, "1m", orm.BarEnrichLimit, wantGap, false)
	if has, err := series.On(sess).HasBarEnrichGap(ctx, stock, ""); err != nil || has {
		t.Fatalf("HasBarEnrichGap after the retry = %v, %v", has, err)
	}
	calls = venue.LimitCalls
	if num := download(venue, stock, "1m", start, end); num != 0 || venue.LimitCalls != calls {
		t.Fatalf("no gap, no request: saved %d calls +%d", num, venue.LimitCalls-calls)
	}

	// ---- future: DayEnd columns on the daily bar only, the previous settlement on every bar ----
	fVenue := &ormtest.RealDBGapVenue{InfoX: &banexg.ExgInfo{ID: "p81"}, Bars: map[string][]*banexg.Kline{}}
	fVenue.Settles = []*banexg.Settlement{
		{Time: at("2024-06-06 00:00"), Price: 3500, OpenInterest: 100},
		{Time: at("2024-06-07 00:00"), Price: 3550, OpenInterest: 120},
	}
	fVenue.SettleErr = errs.NewMsg(errs.CodeNetFail, "settlements down")
	for _, day := range []string{"2024-06-06 00:00", "2024-06-07 00:00"} {
		fVenue.Bars["1d"] = append(fVenue.Bars["1d"], &banexg.Kline{Time: at(day), Open: 3400, High: 3600, Low: 3300, Close: 3500, Volume: 9, Quote: 90})
	}
	// Thursday night and Friday morning (Friday's trading day), ending on a bar of every aggregated timeframe.
	mStart, mEnd := at("2024-06-06 21:00"), at("2024-06-07 10:00")
	fVenue.Bars["1m"] = ormtest.TestCalBars(futureCal, ormtest.TestMinMS, mStart, mEnd)
	mBars := len(fVenue.Bars["1m"])
	if mBars != 180 {
		t.Fatalf("%d future 1m bars", mBars)
	}
	dStart, dEnd := at("2024-06-06 00:00"), at("2024-06-08 00:00")
	if num := download(fVenue, future, "1d", dStart, dEnd); num != 2 {
		t.Fatalf("future 1d: saved %d", num)
	}
	if num := download(fVenue, future, "1m", mStart, mEnd); num != mBars {
		t.Fatalf("future 1m: saved %d", num)
	}
	for _, tf := range []string{"1d", "1m"} {
		if gaps := gapsOf(future, tf, orm.BarEnrichSettle); len(gaps) != 1 {
			t.Fatalf("future %s gap = %+v", tf, gaps)
		}
	}
	for _, row := range read(future, "1d", dStart, dEnd, 2) {
		for _, name := range []string{orm.FieldSettle, orm.FieldOpenInterest, orm.FieldPreSettle} {
			if val, present := row.Values[name]; !present || val != nil {
				t.Fatalf("future 1d bar %d before the retry: %s = %v (present %v)", row.TimeMS, name, val, present)
			}
		}
	}
	fVenue.SettleErr = nil
	if num := download(fVenue, future, "1m", mStart, mEnd); num != 0 {
		t.Fatalf("future covered range was downloaded again: %d", num)
	}
	wantDaily := map[int64]map[string]any{
		at("2024-06-06 00:00"): {orm.FieldSettle: 3500.0, orm.FieldOpenInterest: 100.0, orm.FieldPreSettle: nil},
		at("2024-06-07 00:00"): {orm.FieldSettle: 3550.0, orm.FieldOpenInterest: 120.0, orm.FieldPreSettle: 3500.0},
	}
	same := func(rows []*orm.DataSeries, want func(*orm.DataSeries) map[string]any) bool {
		for _, row := range rows {
			for name, val := range want(row) {
				got, present := row.Values[name]
				if !present || !ormtest.RealDBSameValue(got, val) {
					return false
				}
			}
		}
		return true
	}
	ormtest.RealDBEventually(t, "the settlement columns of the daily bars", func() bool {
		return same(read(future, "1d", dStart, dEnd, 2), func(row *orm.DataSeries) map[string]any { return wantDaily[row.TimeMS] })
	})
	// Intraday: only the previous settlement; the day's own settlement and open interest would be look-ahead.
	ormtest.RealDBEventually(t, "the previous settlement on the 1m bars", func() bool {
		return same(read(future, "1m", mStart, mEnd, mBars), func(*orm.DataSeries) map[string]any {
			return map[string]any{orm.FieldPreSettle: 3500.0, orm.FieldSettle: nil, orm.FieldOpenInterest: nil}
		})
	})
	for _, tf := range orm.StoredKlineTimeframes() {
		if gaps := gapsOf(future, tf, orm.BarEnrichSettle); len(gaps) != 0 {
			t.Fatalf("future %s gap after the retry: %+v", tf, gaps)
		}
	}

	// ---- deleting the bars of a timeframe drops its pending gaps ----
	if err := series.On(sess).RecordBarEnrichGap(ctx, stock.ID, "1m", orm.BarEnrichLimit, at("2024-06-11 09:30"), at("2024-06-11 09:40")); err != nil {
		t.Fatal(err)
	}
	if gaps := gapsOf(stock, "1m", orm.BarEnrichLimit); len(gaps) != 1 {
		t.Fatalf("recorded gap = %+v", gaps)
	}
	// Outside the bar coverage: a retry must keep it (there is no proof the bars are stored).
	if filled, err := series.RetryBarEnrichGaps(ctx, sess, venue, stock, "1m"); err != nil || filled != 0 || len(gapsOf(stock, "1m", orm.BarEnrichLimit)) != 1 {
		t.Fatalf("a gap outside the bar coverage must be kept: filled=%d err=%v", filled, err)
	}
	if err := series.On(sess).DelBarEnrichGaps(ctx, stock, "1m"); err != nil {
		t.Fatal(err)
	}
	if gaps := gapsOf(stock, "1m", orm.BarEnrichLimit); len(gaps) != 0 {
		t.Fatalf("gap after delBarEnrichGaps: %+v", gaps)
	}
}
