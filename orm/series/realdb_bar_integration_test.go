package series

import (
	"context"
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// TestRealDBQuestBarFamilyIO / TestRealDBTimescaleBarFamilyIO run the bar table families end to end on a real
// server (see realdb_integration_test.go for the environment): per family a round trip of every column with
// NULLs and an extension column, the stored aggregation chain, the sranges of the family table, the unfinished
// bar and the legacy banexg.Kline API. Rows are written under sids unique to the run.
func TestRealDBQuestBarFamilyIO(t *testing.T) {
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBBarFamilies(t, storage)
}

func TestRealDBTimescaleBarFamilyIO(t *testing.T) {
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescaledb")
	realDBBarFamilies(t, storage)
}

func realDBBarFamilies(t *testing.T, storage *ormStorage.Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()
	quest := storage.IsQuestDB()

	// Every family table exists after schema setup, with the family's columns only.
	for _, table := range orm.StoredBarTables() {
		fam, _, _ := orm.ParseBarTable(table)
		cols := storagetest.RealDBTableColumns(t, ctx, q, table)
		for _, name := range fam.FieldNames() {
			if !cols[name] {
				t.Fatalf("%s lacks family column %s: %v", table, name, cols)
			}
		}
		for _, other := range orm.BarFamilies() {
			for _, name := range other.FieldNames() {
				if cols[name] && !fam.Has(name) {
					t.Fatalf("%s carries column %s of family %s", table, name, other.Name)
				}
			}
		}
	}

	const tz = "Asia/Shanghai"
	cal := ormtest.TestAShareCalendar(t, 20240101, 20241231, 20240404, 20240405)
	catalog := ormCatalog.NewCatalog()
	base := int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
	run := ormtest.RealDBRunID()
	cases := []ormtest.RealDBBarCase{
		{Family: orm.BarFamilyCrypto, Ins: &orm.Instrument{ID: base, Scope: "p51" + run, Asset: banexg.AssetCrypto, Kind: orm.KindSpot, Symbol: "P51/USDT", Base: "P51", Quote: "USDT"}},
		{Family: orm.BarFamilyFX, Ins: &orm.Instrument{ID: base + 1, Scope: "p51" + run, Asset: banexg.AssetForex, Kind: orm.KindSpot, Symbol: "P51/USD", Base: "P51", Quote: "USD"}},
		{Family: orm.BarFamilyBond, Session: true, Ins: &orm.Instrument{ID: base + 4, Scope: "XP51", Asset: banexg.AssetBond, Kind: orm.KindSpot, Symbol: "P51" + run + "B", Base: "P51", Quote: "USD"}},
		{Family: orm.BarFamilyStock, Session: true, Ins: &orm.Instrument{ID: base + 2, Scope: "XP51", Asset: banexg.AssetStock, Kind: orm.KindSpot, Symbol: "P51" + run + ".SH", Base: "P51", Quote: "CNY"}},
		{Family: orm.BarFamilyFuture, Session: true, Ins: &orm.Instrument{ID: base + 3, Scope: "XP51", Asset: banexg.AssetFuture, Kind: orm.KindFuture, Symbol: "P51" + run + "2406", Base: "P51", Quote: "CNY", Settle: "CNY"}},
	}
	for i := range cases {
		c := &cases[i]
		if c.Session {
			c.Ins = catalogtest.TestBindCalendar(catalog, c.Ins, "XP51"+run, cal)
		} else {
			catalog.Cache(c.Ins)
			c.Ins = catalog.BySID(c.Ins.ID)
		}
		if got := c.Ins.BarFamily().Name; got != c.Family {
			t.Fatalf("%s is stored in family %s, want %s", c.Ins.Symbol, got, c.Family)
		}
		if c.Session == c.Ins.Calendar().Full() {
			t.Fatalf("%s: session calendar = %v", c.Ins.Symbol, !c.Ins.Calendar().Full())
		}
	}
	// The extension column exists on the stock, future and bond 1m tables only.
	extType := "double precision"
	if quest {
		extType = "double"
	}
	for _, fam := range []string{orm.BarFamilyStock, orm.BarFamilyFuture, orm.BarFamilyBond} {
		// QuestDB rejects ADD COLUMN IF NOT EXISTS of an existing column on a WAL table as a no-op statement.
		if storagetest.RealDBTableColumns(t, ctx, q, orm.BarTable(fam, "1m"))[ormtest.RealDBBarExt] {
			continue
		}
		if _, err := q.DB.Exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", orm.BarTable(fam, "1m"), ormtest.RealDBBarExt, extType)); err != nil {
			t.Fatalf("add extension column to %s: %v", orm.BarTable(fam, "1m"), err)
		}
	}
	if cols := storagetest.RealDBTableColumns(t, ctx, q, orm.BarTable(orm.BarFamilyCrypto, "1m")); cols[ormtest.RealDBBarExt] {
		t.Fatalf("an extension column of bar_stock_1m appeared on bar_crypto_1m")
	}

	exchange := &ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: "p51", Min1mHole: 0}}
	for _, c := range cases {
		c := c
		t.Run(c.Family, func(t *testing.T) {
			ins, fam := c.Ins, c.Ins.BarFamily()
			insCal := ins.Calendar()
			ext := c.Session
			// Source bars: one A-share trading day (240 bars) or three hours round the clock.
			var start, end int64
			if c.Session {
				start, end = ormtest.TestCalMS(t, tz, "2024-04-03 00:00"), ormtest.TestCalMS(t, tz, "2024-04-04 00:00")
			} else {
				start = int64(1_712_102_400_000) // 2024-04-03 00:00 UTC
				end = start + 3*ormtest.TestHourMS
			}
			var times []int64
			for _, bar := range ormtest.TestCalBars(insCal, ormtest.TestMinMS, start, end) {
				times = append(times, bar.Time)
			}
			if c.Session && len(times) != 240 || !c.Session && len(times) != 180 {
				t.Fatalf("%d source bars", len(times))
			}
			rows := ormtest.RealDBBarRows(ins, "1m", times, ext)
			lastMS := times[len(times)-1]
			stopMS := insCal.Bind(ormtest.TestMinMS).Next(lastMS)
			options := ormStorage.NewKlineRuntimeOptions(nil, nil, lastMS+ormtest.TestMinMS, storage)
			options.Live = true
			sess := ormCatalog.On(q).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options).WithExchange(exchange)

			n, err := On(sess).Insert(context.Background(), InsertRequest{TimeFrame: "1m", Ins: ins, Rows: rows, AggBig: true})
			if err != nil || n != int64(len(rows)) {
				t.Fatalf("insert 1m: n=%d err=%v", n, err)
			}
			// No recovery marker survives a completed insert.
			// (its removal is a WAL write on QuestDB: wait for it instead of trusting one read).
			ormtest.RealDBEventually(t, "the recovery marker to be cleared", func() bool {
				marker, mErr := On(sess).GetInsKline(ctx, ins.ID, "1m")
				return mErr != nil || marker == nil
			})

			// 1. Round trip of every family column, NULLs and the extension column.
			fields := fam.FieldNames()
			if ext {
				fields = append(fields, ormtest.RealDBBarExt)
			}
			got, err := On(sess).Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1m", Fields: fields, StartMS: times[0], EndMS: lastMS + ormtest.TestMinMS, Limit: 0, WithUnfinished: false})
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
					want := ormtest.RealDBStoredValue(fam, rows[i].Values, name)
					if !present || !reflect.DeepEqual(val, want) {
						t.Fatalf("bar %d column %s = %#v (present %v), want %#v", i, name, val, present, want)
					}
				}
				if len(row.Values) != len(fields) {
					t.Fatalf("bar %d carries %d values, want the %d projected ones: %v", i, len(row.Values), len(fields), row.Values)
				}
			}
			// The default projection is the family's columns; legacy default names resolve through the family.
			def, err := On(sess).Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1m", Fields: orm.DefaultKlineFields(), StartMS: times[0], EndMS: times[0] + ormtest.TestMinMS, Limit: 0, WithUnfinished: false})
			if err != nil || len(def) != 1 {
				t.Fatalf("legacy default projection: %d rows, %v", len(def), err)
			}
			for name := range def[0].Values {
				if !fam.Has(name) {
					t.Fatalf("legacy default projection returned %s, not a column of family %s", name, fam.Name)
				}
			}
			if quoteCol := fam.QuoteField(); quoteCol != "" {
				if _, ok := def[0].Values[quoteCol]; !ok {
					t.Fatalf("legacy quote did not resolve to %s: %v", quoteCol, def[0].Values)
				}
			}

			// 2. sranges are recorded under the family table.
			table := fam.Table("1m")
			if s, e := On(sess).GetKlineRange(context.Background(), ins.ID, "1m"); s != times[0] || e != stopMS {
				t.Fatalf("1m range = %d-%d, want %d-%d", s, e, times[0], stopMS)
			}
			if tbls := storagetest.RealDBSRangeTables(t, ctx, sess, ins.ID); !tbls[table] {
				t.Fatalf("sranges of sid %d are under %v, want %s", ins.ID, tbls, table)
			} else {
				for tbl := range tbls {
					if f, _, ok := orm.ParseBarTable(tbl); !ok || f != fam {
						t.Fatalf("sranges of a %s instrument recorded under %s", fam.Name, tbl)
					}
				}
			}

			// 3. The stored aggregation chain: 1m -> 5m -> 15m (and -> 1h on a session calendar).
			chain := []string{"5m", "15m"}
			if c.Session {
				chain = append(chain, "1h")
			}
			for _, tf := range chain {
				tfMS := int64(ormtest.TfSecsForTest(tf)) * 1000
				bars, qErr := On(sess).Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: tf, StartMS: times[0], EndMS: stopMS, Limit: 0, WithUnfinished: false})
				if qErr != nil {
					t.Fatal(qErr)
				}
				wantBars := map[int64][]*orm.DataSeries{}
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
					want := ormtest.RealDBExpectAgg(fam, wantBars[order[i]])
					for _, name := range fam.FieldNames() {
						val, present := bar.Values[name]
						if !present || !ormtest.RealDBSameValue(val, want[name]) {
							t.Fatalf("%s bar %d column %s = %#v (present %v), want %#v", tf, i, name, val, present, want[name])
						}
					}
				}
				if s, e := On(sess).GetKlineRange(context.Background(), ins.ID, tf); s != order[0] || e != insCal.Bind(tfMS).Next(order[len(order)-1]) {
					t.Fatalf("%s range = %d-%d, want %d-%d", tf, s, e, order[0], insCal.Bind(tfMS).Next(order[len(order)-1]))
				}
			}
			if !c.Session {
				// Round the clock 1h is downloaded, never built from 15m; 1h -> 1d is the second chain.
				if bars, qErr := On(sess).Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1h", StartMS: times[0], EndMS: stopMS, Limit: 0, WithUnfinished: false}); qErr != nil || len(bars) != 0 {
					t.Fatalf("round-the-clock 1h bars were aggregated: %d %v", len(bars), qErr)
				}
				dayStart := int64(1_711_929_600_000) // 2024-04-01 00:00 UTC
				var hours []int64
				for ts := dayStart; ts < dayStart+2*24*ormtest.TestHourMS; ts += ormtest.TestHourMS {
					hours = append(hours, ts)
				}
				hourRows := ormtest.RealDBBarRows(ins, "1h", hours, false)
				hourOpts := options
				hourOpts.NowMS = dayStart + 2*24*ormtest.TestHourMS
				hourSess := sess.WithKlineRuntimeOptions(hourOpts)
				if _, err := On(hourSess).Insert(context.Background(), InsertRequest{TimeFrame: "1h", Ins: ins, Rows: hourRows, AggBig: true}); err != nil {
					t.Fatalf("insert 1h: %v", err)
				}
				days, qErr := On(hourSess).Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1d", StartMS: dayStart, EndMS: dayStart + 2*24*ormtest.TestHourMS, Limit: 0, WithUnfinished: false})
				if qErr != nil || len(days) != 2 {
					t.Fatalf("1d bars = %d, %v; want 2", len(days), qErr)
				}
				for d, bar := range days {
					want := ormtest.RealDBExpectAgg(fam, hourRows[d*24:(d+1)*24])
					for _, name := range fam.FieldNames() {
						if val, present := bar.Values[name]; !present || !ormtest.RealDBSameValue(val, want[name]) {
							t.Fatalf("1d bar %d column %s = %#v, want %#v", d, name, val, want[name])
						}
					}
				}
			}

			// 4. The unfinished bar of the next minute is stored in the Kline shape and read back in the family's.
			unStart := stopMS
			if c.Session {
				unStart = lastMS + ormtest.TestMinMS // the wall-clock minute after the close has no bar; use a cached one
			}
			unbar := &banexg.Kline{Time: unStart, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 7, Quote: 70, BuyVolume: 3, TradeNum: 9}
			if err := On(sess).SetUnfinish(ctx, ins.ID, "1m", unStart+30_000, unbar); err != nil {
				t.Fatalf("set unfinished: %v", err)
			}
			var cached *banexg.Kline
			deadline := time.Now().Add(20 * time.Second)
			for {
				bar, _, _, uErr := On(sess).queryUnfinish(ctx, ins.ID, "1m", unStart)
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
			unRow := orm.NewDataSeriesFromKline(ins, "1m", cached, nil, false, false)
			wantUn := fam.KlineValues(unbar)
			if !reflect.DeepEqual(unRow.Values, wantUn) || unRow.QuoteValue() != map[bool]float64{true: 70, false: 0}[fam.QuoteField() != ""] {
				t.Fatalf("unfinished bar values = %v (quote %v), want %v", unRow.Values, unRow.QuoteValue(), wantUn)
			}
			if !c.Session {
				withUn, qErr := On(sess).Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1m", StartMS: lastMS, EndMS: unStart + ormtest.TestMinMS, Limit: 0, WithUnfinished: true})
				if qErr != nil || len(withUn) != 2 || withUn[1].Closed || !reflect.DeepEqual(withUn[1].Values, wantUn) {
					t.Fatalf("query with the unfinished bar = %d rows, %v: %+v", len(withUn), qErr, withUn)
				}
			}
			if err := On(sess).DelKLineUn(context.Background(), ins.ID, "1m"); err != nil {
				t.Fatalf("delete unfinished: %v", err)
			}

			// 5. The legacy Kline API maps through the family, on a later window of the same instrument.
			var legacyStart int64
			if c.Session {
				legacyStart = ormtest.TestCalMS(t, tz, "2024-04-08 09:30")
			} else {
				legacyStart = start + 24*ormtest.TestHourMS
			}
			klines := make([]*banexg.Kline, 0, 10)
			for i := 0; i < 10; i++ {
				f := float64(i)
				klines = append(klines, &banexg.Kline{Time: legacyStart + int64(i)*ormtest.TestMinMS, Open: 5 + f, High: 6 + f, Low: 4 + f, Close: 5.5 + f,
					Volume: 2 + f, Quote: 20 + f, BuyVolume: 1 + f, TradeNum: int64(3 + i)})
			}
			legacyOpts := options
			legacyOpts.NowMS = klines[9].Time + ormtest.TestMinMS
			legacySess := sess.WithKlineRuntimeOptions(legacyOpts)
			if n, err := On(legacySess).InsertKLinesAuto(ctx, "1m", ins, klines, false); err != nil || n != 10 {
				t.Fatalf("legacy insert: n=%d err=%v", n, err)
			}
			back, err := On(legacySess).QueryOHLCV(ctx, ins, "1m", legacyStart, legacyStart+10*ormtest.TestMinMS, 0, false)
			if err != nil || len(back) != 10 {
				t.Fatalf("legacy query: %d bars, %v", len(back), err)
			}
			for i, bar := range back {
				want := *klines[i]
				if fam.QuoteField() == "" {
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
			series, err := On(legacySess).Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1m", StartMS: legacyStart, EndMS: legacyStart + ormtest.TestMinMS, Limit: 0, WithUnfinished: false})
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
			var batch []*orm.DataSeries
			if err := On(legacySess).QuerySeriesBatch(ctx, map[int32]*orm.Instrument{ins.ID: ins}, "1m", legacyStart, legacyStart+10*ormtest.TestMinMS, 0,
				func(sid int32, rows []*orm.DataSeries) { batch = rows }); err != nil || len(batch) != 10 {
				t.Fatalf("batch read: %d rows, %v", len(batch), err)
			}
			if calc, err := On(legacySess).CalcKLineRanges(ctx, "1m", map[int32]bool{ins.ID: true}); err != nil || calc[ins.ID][0] != times[0] {
				t.Fatalf("CalcKLineRanges = %v, %v", calc, err)
			}

			// 7. The download path of a family with venue-fed columns: Kline -> family values -> enrichment by
			// capability -> the family table. Daily limits and the previous settlement land on every bar;
			// the day's own settlement and open interest stay NULL intraday.
			if !fam.NeedsEnrich() {
				if NewBarEnricher(&ormtest.RealDBEnrichVenue{}, ins, "1m", insCal) != nil {
					t.Fatalf("family %s got an enricher", fam.Name)
				}
				return
			}
			day, prevDay := ormtest.TestCalMS(t, tz, "2024-04-09 00:00"), ormtest.TestCalMS(t, tz, "2024-04-08 00:00")
			venue := &ormtest.RealDBEnrichVenue{
				Limits:  []*banexg.PriceLimit{{Time: day, Upper: 11, Lower: 9, PrevClose: 10}},
				Settles: []*banexg.Settlement{{Time: prevDay, Price: 99, OpenInterest: 500}, {Time: day, Price: 101, OpenInterest: 520}},
			}
			enrichStart := ormtest.TestCalMS(t, tz, "2024-04-09 09:30")
			var feed []*banexg.Kline
			for i := 0; i < 5; i++ {
				feed = append(feed, &banexg.Kline{Time: enrichStart + int64(i)*ormtest.TestMinMS, Open: 10, High: 10.5, Low: 9.5, Close: 10.2, Volume: 7, Quote: 70})
			}
			enricher := NewBarEnricher(venue, ins, "1m", insCal)
			if enricher == nil {
				t.Fatalf("family %s has venue-fed columns but no enricher", fam.Name)
			}
			enricher.SetRange(enrichStart, enrichStart+5*ormtest.TestMinMS)
			fed := KLinesToSeries(ins, "1m", feed, nil, false, true)
			if err := enricher.Enrich(fed); err != nil {
				t.Fatalf("enrich: %v", err)
			}
			enrichOpts := options
			enrichOpts.NowMS = enrichStart + 6*ormtest.TestMinMS
			enrichSess := sess.WithKlineRuntimeOptions(enrichOpts)
			if n, err := On(enrichSess).Insert(context.Background(), InsertRequest{TimeFrame: "1m", Sid: ins.ID, Rows: fed}); err != nil || n != 5 {
				t.Fatalf("insert enriched bars: n=%d err=%v", n, err)
			}
			wantFed := map[string]any{"amount": 70.0}
			if fam.Has(orm.FieldLimitUp) {
				wantFed[orm.FieldLimitUp], wantFed[orm.FieldLimitDown], wantFed[orm.FieldPreClose] = 11.0, 9.0, 10.0
			}
			if fam.Has(orm.FieldSettle) {
				wantFed[orm.FieldPreSettle], wantFed[orm.FieldSettle], wantFed[orm.FieldOpenInterest] = 99.0, nil, nil
			}
			var stored []*orm.DataSeries
			ormtest.RealDBEventually(t, "enriched bars of "+fam.Name, func() bool {
				var qErr *errs.Error
				stored, qErr = On(enrichSess).Read(context.Background(), ReadRequest{Ins: ins, TimeFrame: "1m", StartMS: enrichStart, EndMS: enrichStart + 5*ormtest.TestMinMS, Limit: 0, WithUnfinished: false})
				return qErr == nil && len(stored) == 5
			})
			for _, row := range stored {
				for name, want := range wantFed {
					if got, ok := row.Values[name]; !ok || !ormtest.RealDBSameValue(got, want) {
						t.Fatalf("enriched bar %d: %s = %#v (present %v), want %#v", row.TimeMS, name, got, ok, want)
					}
				}
			}
			if venue.LimitCalls+venue.SettleCalls == 0 || venue.LimitCalls > 2 || venue.SettleCalls > 2 {
				t.Fatalf("venue requests: limits %d settlements %d", venue.LimitCalls, venue.SettleCalls)
			}
		})
	}

	// One batch read across the four families returns every instrument, in sid order.
	exsMap := map[int32]*orm.Instrument{}
	for _, c := range cases {
		exsMap[c.Ins.ID] = c.Ins
	}
	options := ormStorage.NewKlineRuntimeOptions(nil, nil, int64(1_720_000_000_000), storage)
	sess := ormCatalog.On(q).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options).WithExchange(exchange)
	var seen []int32
	if err := On(sess).QuerySeriesBatch(ctx, exsMap, "1m", int64(1_712_000_000_000), int64(1_713_000_000_000), 0, func(sid int32, rows []*orm.DataSeries) {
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
