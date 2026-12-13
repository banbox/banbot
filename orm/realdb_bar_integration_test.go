package orm

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// TestRealDBQuestBarFamilyIO / TestRealDBTimescaleBarFamilyIO run the bar table families end to end on a real
// server (see realdb_integration_test.go for the environment): per family a round trip of every column with
// NULLs and an extension column, the stored aggregation chain, the sranges of the family table, the unfinished
// bar and the legacy banexg.Kline API. Rows are written under sids unique to the run.
func TestRealDBQuestBarFamilyIO(t *testing.T) {
	storage, _ := realDBOpen(t, realDBQuestEnv, "questdb")
	realDBBarFamilies(t, storage)
}

func TestRealDBTimescaleBarFamilyIO(t *testing.T) {
	storage, _ := realDBOpen(t, realDBPgEnv, "timescaledb")
	realDBBarFamilies(t, storage)
}

const realDBBarExt = "p51_ext" // the extension column added to the stock and future 1m tables only

type realDBBarCase struct {
	family  string
	ins     *Instrument
	session bool
}

// realDBBarValue is the deterministic value of a family column of the i-th source bar; nil is NULL and ok=false
// leaves the key out of the row.
func realDBBarValue(field *BarField, i int) (val any, ok bool) {
	if field.ZeroFill {
		if i%4 == 3 {
			return nil, false // missing: written as zero
		}
		if field.Type == "int" {
			return int64(i + 1), true
		}
		return float64(i) + 0.5, true
	}
	switch i % 5 {
	case 3:
		return nil, true // explicit NULL
	case 4:
		return nil, false // missing: written as NULL
	}
	return 100 + float64(i), true
}

// realDBBarRows builds one row per bar time with the OHLCV core, every other family column from
// realDBBarValue and, when ext is set, the extension column.
func realDBBarRows(ins *Instrument, tf string, times []int64, ext bool) []*DataSeries {
	fam := ins.BarFamily()
	cal := ins.Calendar()
	tfMS := int64(tfSecsForTest(tf)) * 1000
	rows := make([]*DataSeries, 0, len(times))
	for i, ts := range times {
		values := map[string]any{
			"open": 10 + float64(i), "high": 12 + float64(i), "low": 9 + float64(i), "close": 11 + float64(i), "volume": 1 + float64(i%3),
		}
		for _, field := range fam.extra {
			if val, ok := realDBBarValue(field, i); ok {
				values[field.Name] = val
			}
		}
		if ext {
			values[realDBBarExt] = float64(i) * 2
		}
		rows = append(rows, &DataSeries{Source: SeriesSourceKline, Sid: ins.ID, TimeMS: ts, EndMS: cal.Bind(tfMS).BarEnd(ts),
			TimeFrame: tf, Closed: true, Values: values, Ins: ins})
	}
	return rows
}

func tfSecsForTest(tf string) int {
	return map[string]int{"1m": 60, "5m": 300, "15m": 900, "1h": 3600, "1d": 86400}[tf]
}

// realDBStoredValue is what a written value reads back as: a missing ZeroFill column is zero, every other
// missing column NULL.
func realDBStoredValue(fam *BarFamily, values map[string]any, name string) any {
	return fam.writeValue(values, name)
}

// realDBExpectAgg aggregates the family columns of the source rows of one bucket by the family rules, the way
// both backends must: NULLs are skipped and a bucket without any value is NULL.
func realDBExpectAgg(fam *BarFamily, rows []*DataSeries) map[string]any {
	out := make(map[string]any, len(fam.Fields))
	for i := range fam.Fields {
		field := &fam.Fields[i]
		var acc any
		for _, row := range rows {
			val := realDBStoredValue(fam, row.Values, field.Name)
			if val == nil {
				continue
			}
			if acc == nil {
				acc = val
				continue
			}
			switch field.Agg {
			case "last":
				acc = val
			case "sum":
				if field.Type == "int" {
					acc = acc.(int64) + val.(int64)
				} else {
					acc = acc.(float64) + val.(float64)
				}
			case "max":
				acc = math.Max(acc.(float64), val.(float64))
			case "min":
				acc = math.Min(acc.(float64), val.(float64))
			}
		}
		out[field.Name] = acc
	}
	return out
}

func realDBBarFamilies(t *testing.T, storage *Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()
	quest := storage.IsQuestDB()

	// Every family table exists after schema setup, with the family's columns only.
	for _, table := range StoredBarTables() {
		fam, _, _ := ParseBarTable(table)
		cols := realDBTableColumns(t, ctx, q, table)
		for _, name := range fam.FieldNames() {
			if !cols[name] {
				t.Fatalf("%s lacks family column %s: %v", table, name, cols)
			}
		}
		for _, other := range BarFamilies() {
			for _, name := range other.FieldNames() {
				if cols[name] && !fam.Has(name) {
					t.Fatalf("%s carries column %s of family %s", table, name, other.Name)
				}
			}
		}
	}

	const tz = "Asia/Shanghai"
	cal := testAShareCalendar(t, 20240101, 20241231, 20240404, 20240405)
	catalog := NewCatalog()
	base := int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
	run := realDBRunID()
	cases := []realDBBarCase{
		{family: BarFamilyCrypto, ins: &Instrument{ID: base, Scope: "p51" + run, Asset: banexg.AssetCrypto, Kind: KindSpot, Symbol: "P51/USDT", Base: "P51", Quote: "USDT"}},
		{family: BarFamilyFX, ins: &Instrument{ID: base + 1, Scope: "p51" + run, Asset: banexg.AssetForex, Kind: KindSpot, Symbol: "P51/USD", Base: "P51", Quote: "USD"}},
		{family: BarFamilyBond, session: true, ins: &Instrument{ID: base + 4, Scope: "XP51", Asset: banexg.AssetBond, Kind: KindSpot, Symbol: "P51" + run + "B", Base: "P51", Quote: "USD"}},
		{family: BarFamilyStock, session: true, ins: &Instrument{ID: base + 2, Scope: "XP51", Asset: banexg.AssetStock, Kind: KindSpot, Symbol: "P51" + run + ".SH", Base: "P51", Quote: "CNY"}},
		{family: BarFamilyFuture, session: true, ins: &Instrument{ID: base + 3, Scope: "XP51", Asset: banexg.AssetFuture, Kind: KindFuture, Symbol: "P51" + run + "2406", Base: "P51", Quote: "CNY", Settle: "CNY"}},
	}
	for i := range cases {
		c := &cases[i]
		if c.session {
			c.ins = testBindCalendar(catalog, c.ins, "XP51"+run, cal)
		} else {
			catalog.Cache(c.ins)
			c.ins = catalog.BySID(c.ins.ID)
		}
		if got := c.ins.BarFamily().Name; got != c.family {
			t.Fatalf("%s is stored in family %s, want %s", c.ins.Symbol, got, c.family)
		}
		if c.session == c.ins.Calendar().Full() {
			t.Fatalf("%s: session calendar = %v", c.ins.Symbol, !c.ins.Calendar().Full())
		}
	}
	// The extension column exists on the stock, future and bond 1m tables only.
	extType := "double precision"
	if quest {
		extType = "double"
	}
	for _, fam := range []string{BarFamilyStock, BarFamilyFuture, BarFamilyBond} {
		// QuestDB rejects ADD COLUMN IF NOT EXISTS of an existing column on a WAL table as a no-op statement.
		if realDBTableColumns(t, ctx, q, BarTable(fam, "1m"))[realDBBarExt] {
			continue
		}
		if _, err := q.db.Exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", BarTable(fam, "1m"), realDBBarExt, extType)); err != nil {
			t.Fatalf("add extension column to %s: %v", BarTable(fam, "1m"), err)
		}
	}
	if cols := realDBTableColumns(t, ctx, q, BarTable(BarFamilyCrypto, "1m")); cols[realDBBarExt] {
		t.Fatalf("an extension column of bar_stock_1m appeared on bar_crypto_1m")
	}

	exchange := &questVisibilityExchangeStub{info: &banexg.ExgInfo{ID: "p51", Min1mHole: 0}}
	for _, c := range cases {
		c := c
		t.Run(c.family, func(t *testing.T) {
			ins, fam := c.ins, c.ins.BarFamily()
			insCal := ins.Calendar()
			ext := c.session
			// Source bars: one A-share trading day (240 bars) or three hours round the clock.
			var start, end int64
			if c.session {
				start, end = testCalMS(t, tz, "2024-04-03 00:00"), testCalMS(t, tz, "2024-04-04 00:00")
			} else {
				start = int64(1_712_102_400_000) // 2024-04-03 00:00 UTC
				end = start + 3*testHourMS
			}
			var times []int64
			for _, bar := range testCalBars(insCal, testMinMS, start, end) {
				times = append(times, bar.Time)
			}
			if c.session && len(times) != 240 || !c.session && len(times) != 180 {
				t.Fatalf("%d source bars", len(times))
			}
			rows := realDBBarRows(ins, "1m", times, ext)
			lastMS := times[len(times)-1]
			stopMS := insCal.Bind(testMinMS).Next(lastMS)
			options := NewKlineRuntimeOptions(nil, nil, lastMS+testMinMS, storage)
			options.Live = true
			sess := q.WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options).WithExchange(exchange)

			n, err := sess.Insert(context.Background(), InsertRequest{TimeFrame: "1m", Ins: ins, Rows: rows, AggBig: true})
			if err != nil || n != int64(len(rows)) {
				t.Fatalf("insert 1m: n=%d err=%v", n, err)
			}
			// No recovery marker survives a completed insert.
			// (its removal is a WAL write on QuestDB: wait for it instead of trusting one read).
			realDBEventually(t, "the recovery marker to be cleared", func() bool {
				marker, mErr := sess.GetInsKline(ctx, ins.ID, "1m")
				return mErr != nil || marker == nil
			})

			// 1. Round trip of every family column, NULLs and the extension column.
			fields := fam.FieldNames()
			if ext {
				fields = append(fields, realDBBarExt)
			}
			got, err := sess.Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1m", Fields: fields, StartMS: times[0], EndMS: lastMS + testMinMS, Limit: 0, WithUnfinished: false})
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != len(rows) {
				t.Fatalf("read %d 1m bars, wrote %d", len(got), len(rows))
			}
			for i, row := range got {
				if row.TimeMS != rows[i].TimeMS || row.EndMS != rows[i].EndMS || row.Ins != ins {
					t.Fatalf("bar %d label = %d/%d, want %d/%d", i, row.TimeMS, row.EndMS, rows[i].TimeMS, rows[i].EndMS)
				}
				for _, name := range fields {
					val, present := row.Values[name]
					want := realDBStoredValue(fam, rows[i].Values, name)
					if !present || !reflect.DeepEqual(val, want) {
						t.Fatalf("bar %d column %s = %#v (present %v), want %#v", i, name, val, present, want)
					}
				}
				if len(row.Values) != len(fields) {
					t.Fatalf("bar %d carries %d values, want the %d projected ones: %v", i, len(row.Values), len(fields), row.Values)
				}
			}
			// The default projection is the family's columns; legacy default names resolve through the family.
			def, err := sess.Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1m", Fields: DefaultKlineFields(), StartMS: times[0], EndMS: times[0] + testMinMS, Limit: 0, WithUnfinished: false})
			if err != nil || len(def) != 1 {
				t.Fatalf("legacy default projection: %d rows, %v", len(def), err)
			}
			for name := range def[0].Values {
				if !fam.Has(name) {
					t.Fatalf("legacy default projection returned %s, not a column of family %s", name, fam.Name)
				}
			}
			if quoteCol := fam.quoteField(); quoteCol != "" {
				if _, ok := def[0].Values[quoteCol]; !ok {
					t.Fatalf("legacy quote did not resolve to %s: %v", quoteCol, def[0].Values)
				}
			}

			// 2. sranges are recorded under the family table.
			table := fam.Table("1m")
			if s, e := sess.GetKlineRange(ins.ID, "1m"); s != times[0] || e != stopMS {
				t.Fatalf("1m range = %d-%d, want %d-%d", s, e, times[0], stopMS)
			}
			if tbls := realDBSRangeTables(t, ctx, sess, ins.ID); !tbls[table] {
				t.Fatalf("sranges of sid %d are under %v, want %s", ins.ID, tbls, table)
			} else {
				for tbl := range tbls {
					if f, _, ok := ParseBarTable(tbl); !ok || f != fam {
						t.Fatalf("sranges of a %s instrument recorded under %s", fam.Name, tbl)
					}
				}
			}

			// 3. The stored aggregation chain: 1m -> 5m -> 15m (and -> 1h on a session calendar).
			chain := []string{"5m", "15m"}
			if c.session {
				chain = append(chain, "1h")
			}
			for _, tf := range chain {
				tfMS := int64(tfSecsForTest(tf)) * 1000
				bars, qErr := sess.Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: tf, StartMS: times[0], EndMS: stopMS, Limit: 0, WithUnfinished: false})
				if qErr != nil {
					t.Fatal(qErr)
				}
				wantBars := map[int64][]*DataSeries{}
				var order []int64
				for _, row := range rows {
					label := insCal.Bind(tfMS).Align(row.TimeMS)
					if _, ok := wantBars[label]; !ok {
						order = append(order, label)
					}
					wantBars[label] = append(wantBars[label], row)
				}
				if len(bars) != len(order) {
					t.Fatalf("%s: %d bars stored, want %d", tf, len(bars), len(order))
				}
				for i, bar := range bars {
					if bar.TimeMS != order[i] {
						t.Fatalf("%s bar %d labelled %d, want %d", tf, i, bar.TimeMS, order[i])
					}
					want := realDBExpectAgg(fam, wantBars[order[i]])
					for _, name := range fam.FieldNames() {
						val, present := bar.Values[name]
						if !present || !realDBSameValue(val, want[name]) {
							t.Fatalf("%s bar %d column %s = %#v (present %v), want %#v", tf, i, name, val, present, want[name])
						}
					}
				}
				if s, e := sess.GetKlineRange(ins.ID, tf); s != order[0] || e != insCal.Bind(tfMS).Next(order[len(order)-1]) {
					t.Fatalf("%s range = %d-%d, want %d-%d", tf, s, e, order[0], insCal.Bind(tfMS).Next(order[len(order)-1]))
				}
			}
			if !c.session {
				// Round the clock 1h is downloaded, never built from 15m; 1h -> 1d is the second chain.
				if bars, qErr := sess.Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1h", StartMS: times[0], EndMS: stopMS, Limit: 0, WithUnfinished: false}); qErr != nil || len(bars) != 0 {
					t.Fatalf("round-the-clock 1h bars were aggregated: %d %v", len(bars), qErr)
				}
				dayStart := int64(1_711_929_600_000) // 2024-04-01 00:00 UTC
				var hours []int64
				for ts := dayStart; ts < dayStart+2*24*testHourMS; ts += testHourMS {
					hours = append(hours, ts)
				}
				hourRows := realDBBarRows(ins, "1h", hours, false)
				hourOpts := options
				hourOpts.NowMS = dayStart + 2*24*testHourMS
				hourSess := sess.WithKlineRuntimeOptions(hourOpts)
				if _, err := hourSess.Insert(context.Background(), InsertRequest{TimeFrame: "1h", Ins: ins, Rows: hourRows, AggBig: true}); err != nil {
					t.Fatalf("insert 1h: %v", err)
				}
				days, qErr := hourSess.Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1d", StartMS: dayStart, EndMS: dayStart + 2*24*testHourMS, Limit: 0, WithUnfinished: false})
				if qErr != nil || len(days) != 2 {
					t.Fatalf("1d bars = %d, %v; want 2", len(days), qErr)
				}
				for d, bar := range days {
					want := realDBExpectAgg(fam, hourRows[d*24:(d+1)*24])
					for _, name := range fam.FieldNames() {
						if val, present := bar.Values[name]; !present || !realDBSameValue(val, want[name]) {
							t.Fatalf("1d bar %d column %s = %#v, want %#v", d, name, val, want[name])
						}
					}
				}
			}

			// 4. The unfinished bar of the next minute is stored in the Kline shape and read back in the family's.
			unStart := stopMS
			if c.session {
				unStart = lastMS + testMinMS // the wall-clock minute after the close has no bar; use a cached one
			}
			unbar := &banexg.Kline{Time: unStart, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 7, Quote: 70, BuyVolume: 3, TradeNum: 9}
			if err := sess.SetUnfinish(ins.ID, "1m", unStart+30_000, unbar); err != nil {
				t.Fatalf("set unfinished: %v", err)
			}
			var cached *banexg.Kline
			deadline := time.Now().Add(20 * time.Second)
			for {
				bar, _, _, uErr := sess.queryUnfinish(ins.ID, "1m", unStart)
				if uErr == nil && bar != nil {
					cached = bar
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("unfinished bar not visible: %v", uErr)
				}
				time.Sleep(100 * time.Millisecond)
			}
			if *cached != *unbar {
				t.Fatalf("unfinished bar = %+v, want %+v", cached, unbar)
			}
			unRow := NewDataSeriesFromKline(ins, "1m", cached, nil, false, false)
			wantUn := fam.KlineValues(unbar)
			if !reflect.DeepEqual(unRow.Values, wantUn) || unRow.QuoteValue() != map[bool]float64{true: 70, false: 0}[fam.quoteField() != ""] {
				t.Fatalf("unfinished bar values = %v (quote %v), want %v", unRow.Values, unRow.QuoteValue(), wantUn)
			}
			if !c.session {
				withUn, qErr := sess.Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1m", StartMS: lastMS, EndMS: unStart + testMinMS, Limit: 0, WithUnfinished: true})
				if qErr != nil || len(withUn) != 2 || withUn[1].Closed || !reflect.DeepEqual(withUn[1].Values, wantUn) {
					t.Fatalf("query with the unfinished bar = %d rows, %v: %+v", len(withUn), qErr, withUn)
				}
			}
			if err := sess.DelKLineUn(ins.ID, "1m"); err != nil {
				t.Fatalf("delete unfinished: %v", err)
			}

			// 5. The legacy Kline API maps through the family, on a later window of the same instrument.
			var legacyStart int64
			if c.session {
				legacyStart = testCalMS(t, tz, "2024-04-08 09:30")
			} else {
				legacyStart = start + 24*testHourMS
			}
			klines := make([]*banexg.Kline, 0, 10)
			for i := 0; i < 10; i++ {
				f := float64(i)
				klines = append(klines, &banexg.Kline{Time: legacyStart + int64(i)*testMinMS, Open: 5 + f, High: 6 + f, Low: 4 + f, Close: 5.5 + f,
					Volume: 2 + f, Quote: 20 + f, BuyVolume: 1 + f, TradeNum: int64(3 + i)})
			}
			legacyOpts := options
			legacyOpts.NowMS = klines[9].Time + testMinMS
			legacySess := sess.WithKlineRuntimeOptions(legacyOpts)
			if n, err := legacySess.InsertKLinesAuto("1m", ins, klines, false); err != nil || n != 10 {
				t.Fatalf("legacy insert: n=%d err=%v", n, err)
			}
			back, err := legacySess.QueryOHLCV(ins, "1m", legacyStart, legacyStart+10*testMinMS, 0, false)
			if err != nil || len(back) != 10 {
				t.Fatalf("legacy query: %d bars, %v", len(back), err)
			}
			for i, bar := range back {
				want := *klines[i]
				if fam.quoteField() == "" {
					want.Quote = 0
				}
				if _, ok := fam.Field("buy_volume"); !ok {
					want.BuyVolume = 0
				}
				if _, ok := fam.Field("trade_num"); !ok {
					want.TradeNum = 0
				}
				if *bar != want {
					t.Fatalf("legacy bar %d = %+v, want %+v", i, bar, want)
				}
			}
			series, err := legacySess.Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1m", StartMS: legacyStart, EndMS: legacyStart + testMinMS, Limit: 0, WithUnfinished: false})
			if err != nil || len(series) != 1 {
				t.Fatalf("series of a legacy bar: %d, %v", len(series), err)
			}
			for i := range fam.Fields {
				field := &fam.Fields[i]
				val, present := series[0].Values[field.Name]
				if !present {
					t.Fatalf("column %s is absent from a read row", field.Name)
				}
				if field.Kline == "" && val != nil {
					t.Fatalf("column %s of a bar written through the Kline API = %#v, want NULL until enriched", field.Name, val)
				}
				if field.Kline != "" && val == nil {
					t.Fatalf("Kline-fed column %s is NULL", field.Name)
				}
			}
			for _, legacy := range []string{"quote", "buy_volume", "trade_num"} {
				if _, ok := series[0].Values[legacy]; ok && !fam.Has(legacy) {
					t.Fatalf("a %s bar carries the crypto column %s", fam.Name, legacy)
				}
			}

			// 6. The batch read serves the instrument from its family table.
			var batch []*DataSeries
			if err := legacySess.QuerySeriesBatch(map[int32]*Instrument{ins.ID: ins}, "1m", legacyStart, legacyStart+10*testMinMS, 0,
				func(sid int32, rows []*DataSeries) { batch = rows }); err != nil || len(batch) != 10 {
				t.Fatalf("batch read: %d rows, %v", len(batch), err)
			}
			if calc, err := legacySess.CalcKLineRanges("1m", map[int32]bool{ins.ID: true}); err != nil || calc[ins.ID][0] != times[0] {
				t.Fatalf("CalcKLineRanges = %v, %v", calc, err)
			}

			// 7. The download path of a family with venue-fed columns: Kline -> family values -> enrichment by
			// capability -> the family table. Daily limits and the previous settlement land on every bar;
			// the day's own settlement and open interest stay NULL intraday.
			if !fam.NeedsEnrich() {
				if NewBarEnricher(&realDBEnrichVenue{}, ins, "1m", insCal) != nil {
					t.Fatalf("family %s got an enricher", fam.Name)
				}
				return
			}
			day, prevDay := testCalMS(t, tz, "2024-04-09 00:00"), testCalMS(t, tz, "2024-04-08 00:00")
			venue := &realDBEnrichVenue{
				limits:  []*banexg.PriceLimit{{Time: day, Upper: 11, Lower: 9, PrevClose: 10}},
				settles: []*banexg.Settlement{{Time: prevDay, Price: 99, OpenInterest: 500}, {Time: day, Price: 101, OpenInterest: 520}},
			}
			enrichStart := testCalMS(t, tz, "2024-04-09 09:30")
			var feed []*banexg.Kline
			for i := 0; i < 5; i++ {
				feed = append(feed, &banexg.Kline{Time: enrichStart + int64(i)*testMinMS, Open: 10, High: 10.5, Low: 9.5, Close: 10.2, Volume: 7, Quote: 70})
			}
			enricher := NewBarEnricher(venue, ins, "1m", insCal)
			if enricher == nil {
				t.Fatalf("family %s has venue-fed columns but no enricher", fam.Name)
			}
			enricher.SetRange(enrichStart, enrichStart+5*testMinMS)
			fed := KLinesToSeries(ins, "1m", feed, nil, false, true)
			if err := enricher.Enrich(fed); err != nil {
				t.Fatalf("enrich: %v", err)
			}
			enrichOpts := options
			enrichOpts.NowMS = enrichStart + 6*testMinMS
			enrichSess := sess.WithKlineRuntimeOptions(enrichOpts)
			if n, err := enrichSess.Insert(context.Background(), InsertRequest{TimeFrame: "1m", Sid: ins.ID, Rows: fed}); err != nil || n != 5 {
				t.Fatalf("insert enriched bars: n=%d err=%v", n, err)
			}
			wantFed := map[string]any{"amount": 70.0}
			if fam.Has(FieldLimitUp) {
				wantFed[FieldLimitUp], wantFed[FieldLimitDown], wantFed[FieldPreClose] = 11.0, 9.0, 10.0
			}
			if fam.Has(FieldSettle) {
				wantFed[FieldPreSettle], wantFed[FieldSettle], wantFed[FieldOpenInterest] = 99.0, nil, nil
			}
			var stored []*DataSeries
			realDBEventually(t, "enriched bars of "+fam.Name, func() bool {
				var qErr *errs.Error
				stored, qErr = enrichSess.Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1m", StartMS: enrichStart, EndMS: enrichStart + 5*testMinMS, Limit: 0, WithUnfinished: false})
				return qErr == nil && len(stored) == 5
			})
			for _, row := range stored {
				for name, want := range wantFed {
					if got, ok := row.Values[name]; !ok || !realDBSameValue(got, want) {
						t.Fatalf("enriched bar %d: %s = %#v (present %v), want %#v", row.TimeMS, name, got, ok, want)
					}
				}
			}
			if venue.limitCalls+venue.settleCalls == 0 || venue.limitCalls > 2 || venue.settleCalls > 2 {
				t.Fatalf("venue requests: limits %d settlements %d", venue.limitCalls, venue.settleCalls)
			}
		})
	}

	// One batch read across the four families returns every instrument, in sid order.
	exsMap := map[int32]*Instrument{}
	for _, c := range cases {
		exsMap[c.ins.ID] = c.ins
	}
	options := NewKlineRuntimeOptions(nil, nil, int64(1_720_000_000_000), storage)
	sess := q.WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options).WithExchange(exchange)
	var seen []int32
	if err := sess.QuerySeriesBatch(exsMap, "1m", int64(1_712_000_000_000), int64(1_713_000_000_000), 0, func(sid int32, rows []*DataSeries) {
		seen = append(seen, sid)
		if len(rows) == 0 {
			t.Errorf("mixed-family batch returned no rows for sid %d", sid)
			return
		}
		fam := exsMap[sid].BarFamily()
		for name := range rows[0].Values {
			if !fam.Has(name) {
				t.Errorf("mixed-family batch: sid %d row carries %s, not of family %s", sid, name, fam.Name)
			}
		}
	}); err != nil {
		t.Fatal(err)
	}
	if want := []int32{base, base + 1, base + 2, base + 3, base + 4}; !reflect.DeepEqual(seen, want) {
		t.Fatalf("mixed-family batch order = %v, want %v", seen, want)
	}
}

// realDBEventually polls cond for up to 30 seconds: a QuestDB WAL write is visible only after it is applied.
// realDBEnrichVenue is a data venue with the price-limit and the settlement capability.
type realDBEnrichVenue struct {
	banexg.BanExchange
	limits      []*banexg.PriceLimit
	settles     []*banexg.Settlement
	limitCalls  int
	settleCalls int
}

func (v *realDBEnrichVenue) FetchPriceLimits(string, int64, int, map[string]interface{}) ([]*banexg.PriceLimit, *errs.Error) {
	v.limitCalls++
	return v.limits, nil
}

func (v *realDBEnrichVenue) FetchSettlements(string, int64, int, map[string]interface{}) ([]*banexg.Settlement, *errs.Error) {
	v.settleCalls++
	return v.settles, nil
}

func realDBEventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func realDBSameValue(got, want any) bool {
	if g, ok := got.(float64); ok {
		if w, ok := want.(float64); ok {
			return math.Abs(g-w) < 1e-9
		}
	}
	return reflect.DeepEqual(got, want)
}

// realDBTableColumns lists the columns of a table on either backend.
func realDBTableColumns(t *testing.T, ctx context.Context, q *Queries, table string) map[string]bool {
	t.Helper()
	sql := fmt.Sprintf(`SELECT "column" FROM table_columns('%s')`, table)
	if !q.storage.IsQuestDB() {
		sql = fmt.Sprintf(`SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = '%s'`, table)
	}
	rows, err := q.db.Query(ctx, sql)
	if err != nil {
		t.Fatalf("columns of %s: %v", table, err)
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		out[name] = true
	}
	if err := rows.Err(); err != nil || len(out) == 0 {
		t.Fatalf("columns of %s: %v %v", table, out, err)
	}
	return out
}

// realDBSRangeTables is the set of tbl values of the live sranges of a sid.
func realDBSRangeTables(t *testing.T, ctx context.Context, q *Queries, sid int32) map[string]bool {
	t.Helper()
	sql := `SELECT DISTINCT tbl FROM sranges WHERE sid = $1`
	if q.storage.IsQuestDB() {
		sql = `SELECT DISTINCT tbl FROM (SELECT * FROM sranges_q LATEST BY sid, tbl, timeframe, start_ms WHERE sid = $1) WHERE coalesce(is_deleted, false) = false`
	}
	rows, err := q.db.Query(ctx, sql, sid)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var tbl string
		if err := rows.Scan(&tbl); err != nil {
			t.Fatal(err)
		}
		out[tbl] = true
	}
	return out
}

var _ = calendar.FullDay
