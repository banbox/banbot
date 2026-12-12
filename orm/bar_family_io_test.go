package orm

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func barFamilyTestInstrument(sid int32, asset, kind string) *Instrument {
	return &Instrument{ID: sid, Scope: "T", Asset: asset, Kind: kind, Symbol: "S" + asset + kind, Base: "S", Quote: "Q"}
}

var barFamilyTestIns = map[string]*Instrument{
	BarFamilyCrypto: barFamilyTestInstrument(11, banexg.AssetCrypto, KindSpot),
	BarFamilyStock:  barFamilyTestInstrument(12, banexg.AssetStock, KindSpot),
	BarFamilyFuture: barFamilyTestInstrument(13, banexg.AssetFuture, KindFuture),
	BarFamilyFX:     barFamilyTestInstrument(14, banexg.AssetForex, KindSpot),
}

// Every family column declares an aggregation rule the merge and the SQL path implement, a storage type, and
// at most one column per Kline member; the OHLCV core leads every family.
func TestBarFamilyDataIsComplete(t *testing.T) {
	for _, fam := range BarFamilies() {
		members := map[string]string{}
		for i := range fam.Fields {
			field := &fam.Fields[i]
			if field.agg == barAggOther {
				t.Errorf("%s.%s: aggregation rule %q is not implemented", fam.Name, field.Name, field.Agg)
			}
			if field.Type != "float" && field.Type != "int" {
				t.Errorf("%s.%s: type %q", fam.Name, field.Name, field.Type)
			}
			if field.Kline != "" {
				if other, dup := members[field.Kline]; dup {
					t.Errorf("%s: Kline member %s feeds both %s and %s", fam.Name, field.Kline, other, field.Name)
				}
				members[field.Kline] = field.Name
			}
			if i < len(ohlcvBarFields) && field.Name != ohlcvBarFields[i].Name {
				t.Errorf("%s: column %d is %s, want the OHLCV core first", fam.Name, i, field.Name)
			}
			if isBarKeyColumn(field.Name) {
				t.Errorf("%s.%s collides with a structural column", fam.Name, field.Name)
			}
		}
		for _, tf := range StoredKlineTimeframes() {
			if _, err := fam.Partition(tf); err != nil {
				t.Errorf("%v", err)
			}
		}
	}
	if !reflect.DeepEqual(BarFamilyByName(BarFamilyCrypto).FieldNames(), DefaultKlineFields()) {
		t.Fatalf("the default kline fields are not the crypto family columns")
	}
}

// The legacy Kline boundary maps through the family in both directions.
func TestLegacyKlineMapsThroughFamily(t *testing.T) {
	bar := &banexg.Kline{Time: 60_000, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 10, Quote: 15, BuyVolume: 4, TradeNum: 3}
	want := map[string]map[string]any{
		BarFamilyCrypto: {"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0, "quote": 15.0, "buy_volume": 4.0, "trade_num": int64(3)},
		BarFamilyStock:  {"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0, "amount": 15.0},
		BarFamilyFuture: {"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0, "amount": 15.0},
		BarFamilyFX:     {"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0},
	}
	for name, ins := range barFamilyTestIns {
		fam := ins.BarFamily()
		if fam.Name != name {
			t.Fatalf("%s/%s is stored in %s, want %s", ins.Asset, ins.Kind, fam.Name, name)
		}
		row := NewDataSeriesFromKline(ins, "1m", bar, nil, false, true)
		if !reflect.DeepEqual(row.Values, want[name]) {
			t.Fatalf("%s: values = %v, want %v", name, row.Values, want[name])
		}
		wantQuote := 15.0
		if fam.quoteField() == "" {
			wantQuote = 0
		}
		if got := row.QuoteValue(); got != wantQuote {
			t.Fatalf("%s: QuoteValue = %v, want %v", name, got, wantQuote)
		}
		back, err := SeriesToKLines(KLinesToSeries(ins, "1m", []*banexg.Kline{bar}, nil, false, true), ins)
		if err != nil {
			t.Fatal(err)
		}
		wantBar := *bar
		wantBar.Quote = wantQuote
		if !fam.Has("buy_volume") {
			wantBar.BuyVolume, wantBar.TradeNum = 0, 0
		}
		if *back[0] != wantBar {
			t.Fatalf("%s: Kline round trip = %+v, want %+v", name, back[0], wantBar)
		}
		// A NULL quote-fed column reads as zero; a missing OHLCV column is an error.
		values := fam.KlineValues(bar)
		if col := fam.quoteField(); col != "" {
			values[col] = nil
		}
		if k, err := fam.Kline(bar.Time, values); err != nil || k.Quote != 0 || k.Close != 1.5 {
			t.Fatalf("%s: Kline with NULL quote = %+v, %v", name, k, err)
		}
		delete(values, "close")
		if _, err := fam.Kline(bar.Time, values); err == nil {
			t.Fatalf("%s: a row without close mapped to a Kline", name)
		}
	}
	// No instrument: the default family, exactly the previous eight columns.
	row := NewDataSeriesFromKline(nil, "1m", bar, nil, false, true)
	if !reflect.DeepEqual(row.Values, want[BarFamilyCrypto]) || row.QuoteValue() != 15 {
		t.Fatalf("default family values = %v", row.Values)
	}
}

func TestBarFamilyResolveFields(t *testing.T) {
	stock, crypto, fx := BarFamilyByName(BarFamilyStock), BarFamilyByName(BarFamilyCrypto), BarFamilyByName(BarFamilyFX)
	if got := stock.ResolveFields(nil); !reflect.DeepEqual(got, stock.FieldNames()) {
		t.Fatalf("empty projection = %v", got)
	}
	// The legacy default list resolves to the family's Kline-fed columns; unknown names are extension columns.
	if got, want := stock.ResolveFields(append(DefaultKlineFields(), "limit_up", "my_ext", "quote")),
		[]string{"open", "high", "low", "close", "volume", "amount", "limit_up", "my_ext"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("stock projection = %v, want %v", got, want)
	}
	if got, want := fx.ResolveFields(DefaultKlineFields()), []string{"open", "high", "low", "close", "volume"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("fx projection = %v, want %v", got, want)
	}
	// The default family keeps every name as asked: `amount` there is an extension column.
	if got, want := crypto.ResolveFields([]string{"close", "amount", "close"}), []string{"close", "amount"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("crypto projection = %v, want %v", got, want)
	}
}

func TestBarFamilyWriteValue(t *testing.T) {
	crypto, stock := BarFamilyByName(BarFamilyCrypto), BarFamilyByName(BarFamilyStock)
	empty := map[string]any{}
	if crypto.writeValue(empty, "quote") != float64(0) || crypto.writeValue(empty, "buy_volume") != float64(0) || crypto.writeValue(empty, "trade_num") != int64(0) {
		t.Fatal("missing ZeroFill columns are not written as zero")
	}
	for _, name := range []string{"amount", "pre_close", "limit_up", "limit_down", "close", "my_ext"} {
		if stock.writeValue(empty, name) != nil {
			t.Fatalf("missing %s is not written as NULL", name)
		}
	}
	// An explicit nil is NULL even for a ZeroFill column; a present value is written as is.
	if crypto.writeValue(map[string]any{"quote": nil}, "quote") != nil || stock.writeValue(map[string]any{"amount": 3.5}, "amount") != 3.5 {
		t.Fatal("present values are not written as given")
	}
	// `quote` is not a column of the stock family: missing means NULL there.
	if stock.writeValue(empty, "quote") != nil {
		t.Fatal("a crypto ZeroFill column leaked into the stock family")
	}
}

// Resampling aggregates every family column by its rule: sums skip NULLs (ZeroFill sums count missing as zero),
// first/last take the first/last known value, and a column without any value in the bucket stays absent/NULL.
func TestResampleAggregatesFamilyColumns(t *testing.T) {
	mk := func(ins *Instrument, i int, extra map[string]any) *DataSeries {
		values := map[string]any{"open": 10.0 + float64(i), "high": 20.0 + float64(i), "low": 5.0 - float64(i), "close": 11.0 + float64(i), "volume": 1.0}
		for k, v := range extra {
			values[k] = v
		}
		return &DataSeries{Source: SeriesSourceKline, Sid: ins.ID, Ins: ins, TimeMS: int64(i) * 60_000, EndMS: int64(i+1) * 60_000, TimeFrame: "1m", Closed: true, Values: values}
	}
	agg := func(ins *Instrument, rows []*DataSeries) map[string]any {
		t.Helper()
		out, done, err := ResampleDataSeries(ins, "5m", rows, nil, 300_000, 0, 60_000, calendar.FullDay, false)
		if err != nil || !done || len(out) != 1 {
			t.Fatalf("resample: %d bars, done=%v, err=%v", len(out), done, err)
		}
		return out[0].Values
	}
	core5 := map[string]any{"open": 10.0, "high": 24.0, "low": 1.0, "close": 15.0, "volume": 5.0}
	with := func(extra map[string]any) map[string]any {
		out := map[string]any{}
		for k, v := range core5 {
			out[k] = v
		}
		for k, v := range extra {
			out[k] = v
		}
		return out
	}

	stock := barFamilyTestIns[BarFamilyStock]
	got := agg(stock, []*DataSeries{
		mk(stock, 0, map[string]any{"amount": nil, "pre_close": nil, "limit_up": 11.0, "limit_down": 9.0}),
		mk(stock, 1, map[string]any{"amount": 100.0, "pre_close": 10.0, "limit_up": 11.0, "limit_down": 9.0}),
		mk(stock, 2, map[string]any{"amount": 50.0, "pre_close": 10.5}),
		mk(stock, 3, map[string]any{"limit_up": 12.0, "limit_down": nil}),
		mk(stock, 4, map[string]any{"amount": nil}),
	})
	if want := with(map[string]any{"amount": 150.0, "pre_close": 10.0, "limit_up": 12.0, "limit_down": 9.0}); !reflect.DeepEqual(got, want) {
		t.Fatalf("stock bucket = %v, want %v", got, want)
	}
	// All sources NULL or missing: the column stays NULL / absent, never zero.
	got = agg(stock, []*DataSeries{mk(stock, 0, map[string]any{"amount": nil}), mk(stock, 1, nil), mk(stock, 2, nil), mk(stock, 3, nil), mk(stock, 4, nil)})
	if val, ok := got["amount"]; !ok || val != nil {
		t.Fatalf("all-NULL amount aggregated to %#v (present %v)", val, ok)
	}
	if _, ok := got["limit_up"]; ok {
		t.Fatalf("a column no source carries appeared: %v", got)
	}

	future := barFamilyTestIns[BarFamilyFuture]
	got = agg(future, []*DataSeries{
		mk(future, 0, map[string]any{"amount": 1.0, "oi": 500.0, "pre_settle": 99.0}),
		mk(future, 1, map[string]any{"amount": 2.0, "oi": 510.0, "pre_settle": 99.0}),
		mk(future, 2, map[string]any{"amount": 3.0, "oi": nil}),
		mk(future, 3, map[string]any{"amount": 4.0, "oi": 530.0, "settle": 101.0}),
		mk(future, 4, map[string]any{"amount": 5.0}),
	})
	if want := with(map[string]any{"amount": 15.0, "oi": 530.0, "settle": 101.0, "pre_settle": 99.0}); !reflect.DeepEqual(got, want) {
		t.Fatalf("future bucket = %v, want %v", got, want)
	}

	fx := barFamilyTestIns[BarFamilyFX]
	if got = agg(fx, []*DataSeries{mk(fx, 0, nil), mk(fx, 1, nil), mk(fx, 2, nil), mk(fx, 3, nil), mk(fx, 4, nil)}); !reflect.DeepEqual(got, core5) {
		t.Fatalf("fx bucket = %v, want %v", got, core5)
	}

	// Crypto regression: quote, buy_volume and trade_num are always present sums (missing counts as zero), with
	// and without an instrument, exactly as the single kline family behaved.
	for _, ins := range []*Instrument{barFamilyTestIns[BarFamilyCrypto], nil} {
		rows := make([]*DataSeries, 5)
		for i := range rows {
			src := barFamilyTestIns[BarFamilyCrypto]
			rows[i] = mk(src, i, map[string]any{"quote": 2.0, "buy_volume": 0.5, "trade_num": int64(3)})
			rows[i].Ins = ins
		}
		delete(rows[2].Values, "quote")
		delete(rows[2].Values, "trade_num")
		if want := with(map[string]any{"quote": 8.0, "buy_volume": 2.5, "trade_num": int64(12)}); !reflect.DeepEqual(agg(ins, rows), want) {
			t.Fatalf("crypto bucket (ins %v) = %v, want %v", ins != nil, agg(ins, rows), want)
		}
		for i := range rows {
			delete(rows[i].Values, "quote")
			delete(rows[i].Values, "buy_volume")
			delete(rows[i].Values, "trade_num")
		}
		if want := with(map[string]any{"quote": 0.0, "buy_volume": 0.0, "trade_num": int64(0)}); !reflect.DeepEqual(agg(ins, rows), want) {
			t.Fatalf("crypto bucket without the optional columns = %v, want %v", agg(ins, rows), want)
		}
	}
	// A column of another family on a crypto row is an extension column there: aggregated by the family data
	// of that name (amount = sum), and Instrument.AggRules / RegisterFieldAggRule still take precedence.
	crypto := barFamilyTestIns[BarFamilyCrypto]
	rows := make([]*DataSeries, 5)
	for i := range rows {
		rows[i] = mk(crypto, i, map[string]any{"amount": 2.0, "oi": float64(i)})
	}
	got = agg(crypto, rows)
	if got["amount"] != 10.0 || got["oi"] != 4.0 {
		t.Fatalf("foreign family columns on a crypto bucket = amount %v oi %v", got["amount"], got["oi"])
	}
	info := NewSeriesInfo(SeriesSourceKline, "1m", nil)
	overridden := *stock
	overridden.AggRules = `{"amount":"last"}`
	for field, want := range map[string]string{"amount": "sum", "pre_close": "first", "limit_up": "last", "settle": "last", "open": "first", "high": "max", "low": "min", "trade_num": "sum", "unknown_ext": "last"} {
		if got := seriesAggRule(info, stock, field); got != want {
			t.Errorf("rule of %s = %s, want %s", field, got, want)
		}
	}
	if got := seriesAggRule(info, &overridden, "amount"); got != "last" {
		t.Fatalf("Instrument.AggRules did not override the family rule: %s", got)
	}
	if got := seriesAggRule(NewSeriesInfo("custom_src", "1m", nil), stock, "amount"); got != "last" {
		t.Fatalf("family rules leaked into a non-OHLC source: %s", got)
	}
}

// The QuestDB bulk insert names the family's columns and writes NULL / zero by the family data.
func TestQuestInsertUsesFamilyColumnsAndNulls(t *testing.T) {
	storage := testStorage(t, true)
	for name, ins := range barFamilyTestIns {
		fam := ins.BarFamily()
		var gotSQL string
		var gotArgs []any
		db := &visibilityDBStub{exec: func(sql string, args ...interface{}) (pgconn.CommandTag, error) {
			gotSQL, gotArgs = sql, args
			return pgconn.NewCommandTag("INSERT 0 1"), nil
		}}
		row := &DataSeries{Sid: ins.ID, TimeMS: 60_000, Values: map[string]any{"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 3.0, "my_ext": 7.0}}
		if n, err := storage.NewQueries(db).insertOHLCVRowsLocked(fam, "1m", []*DataSeries{row}); err != nil || n != 1 {
			t.Fatalf("%s: insert n=%d err=%v", name, n, err)
		}
		cols := append([]string{"sid", "ts"}, fam.FieldNames()...)
		cols = append(cols, "my_ext")
		wantSQL := `insert into "` + fam.Table("1m") + `" (` + strings.Join(quoteSeriesFields(cols), ", ") + `) values (`
		if !strings.HasPrefix(gotSQL, wantSQL) {
			t.Fatalf("%s: insert SQL = %s\nwant prefix %s", name, gotSQL, wantSQL)
		}
		if len(gotArgs) != len(cols) {
			t.Fatalf("%s: %d args for %d columns", name, len(gotArgs), len(cols))
		}
		for i, col := range cols[2:] {
			want := fam.writeValue(row.Values, col)
			if !reflect.DeepEqual(gotArgs[i+2], want) {
				t.Fatalf("%s: column %s written as %#v, want %#v", name, col, gotArgs[i+2], want)
			}
			if field, ok := fam.Field(col); ok && i >= len(ohlcvBarFields) && !field.ZeroFill && gotArgs[i+2] != nil {
				t.Fatalf("%s: missing column %s must be NULL", name, col)
			}
		}
		// The PostgreSQL COPY source yields the same columns and values.
		src := &seriesRowSource{rows: []*DataSeries{row}, fam: fam, fields: fam.insertColumns("time", []string{"my_ext"})[2:]}
		if !src.Next() {
			t.Fatal("empty copy source")
		}
		vals := make([]any, len(cols))
		src.Fill(vals)
		if len(vals) != len(cols) || vals[0] != ins.ID || vals[1] != int64(60_000) || !reflect.DeepEqual(vals[2:], gotArgs[2:]) {
			t.Fatalf("%s: copy values = %v, want %v", name, vals, gotArgs)
		}
	}
}

// The write-after-read wait of an inserted bar probes the family table of the sid; when the row never becomes
// visible it times out (the caller keeps its ins_kline recovery marker) and a suspended WAL names that table.
func TestQuestKlineTimestampWaitUsesFamilyTable(t *testing.T) {
	storage := testStorage(t, true)
	stock := barFamilyTestIns[BarFamilyStock]
	catalog := NewCatalog()
	catalog.Cache(stock)
	probe := func(suspended bool) (DBTX, *[]string) {
		var tables []string
		return walProbeDB{&visibilityDBStub{queryRow: func(sql string, args ...interface{}) pgx.Row {
			if strings.Contains(sql, "wal_tables()") {
				tables = append(tables, args[0].(string))
				return visibilityRowStub{scan: func(dest ...interface{}) error {
					*dest[0].(*int64), *dest[1].(*int64), *dest[2].(*bool) = 9, 4, suspended
					return nil
				}}
			}
			if !strings.Contains(sql, "FROM bar_stock_1m") {
				t.Fatalf("row probe does not read the family table: %s", sql)
			}
			return visibilityRowStub{scan: func(dest ...interface{}) error {
				*dest[0].(*bool) = false
				return nil
			}}
		}}}, &tables
	}
	storage.opts.Visibility.Poll = adjPollScript(3)
	db, tables := probe(false)
	q := storage.NewQueries(db).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(testKlineOptions(storage))
	err := waitForQuestKlineTimestampVisible(context.Background(), q, stock.ID, "1m", 60_000)
	if err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("expected a visibility timeout, got %v", err)
	}
	if len(*tables) == 0 || (*tables)[0] != "bar_stock_1m" {
		t.Fatalf("WAL state probed for %v, want bar_stock_1m", *tables)
	}
	db, _ = probe(true)
	q = storage.NewQueries(db).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(testKlineOptions(storage))
	err = waitForQuestKlineTimestampVisible(context.Background(), q, stock.ID, "1m", 60_000)
	if err == nil || err.Code != core.ErrDbReadFail || !strings.Contains(err.Error(), "ALTER TABLE bar_stock_1m RESUME WAL") {
		t.Fatalf("suspended WAL of the family table is not reported: %v", err)
	}
	// A sid the catalog does not know is stored in the default family.
	if got := q.barTable(999, "1m"); got != "bar_crypto_1m" {
		t.Fatalf("unknown sid resolves to %s", got)
	}
}

// barDelDB records which tables DelKLines reads on top of the in-memory QuestDB double.
type barDelDB struct {
	*memQuestBarDB
	read []string
}

func (db *barDelDB) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if strings.HasPrefix(sql, `SELECT "sid", count(*) FROM `) {
		db.read = append(db.read, unquoteIdent(strings.Fields(sql)[4]))
	}
	return db.memQuestBarDB.Query(ctx, sql, args...)
}

func (db *barDelDB) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	panic("unexpected CopyFrom")
}

// DelKLines removes each sid from its own family table. A table is rewritten only after its source snapshot was
// captured and verified: when that fails nothing is created, renamed or dropped and the rows stay.
func TestDelKLinesRunsPerFamilyAndVerifiesBeforeSwap(t *testing.T) {
	storage := testStorage(t, true)
	stock, crypto := barFamilyTestIns[BarFamilyStock], barFamilyTestIns[BarFamilyCrypto]
	catalog := NewCatalog()
	catalog.Cache(stock)
	catalog.Cache(crypto)
	newDB := func() *barDelDB {
		db := &barDelDB{memQuestBarDB: newMemQuestBarDB()}
		for _, table := range StoredBarTables() {
			db.tables[table] = map[int32]int64{}
		}
		db.tables["bar_stock_1m"] = map[int32]int64{stock.ID: 10, 500: 2}
		db.tables["bar_crypto_1m"] = map[int32]int64{crypto.ID: 1, 600: 100}
		return db
	}
	destructive := func(db *barDelDB) []string {
		var out []string
		for _, sql := range db.execs {
			upper := strings.ToUpper(strings.TrimSpace(sql))
			if strings.HasPrefix(upper, "CREATE") || strings.HasPrefix(upper, "RENAME") || strings.HasPrefix(upper, "DROP") {
				out = append(out, sql)
			}
		}
		return out
	}

	// Below half of a table's rows: sranges already hide them, no rewrite.
	db := newDB()
	q := storage.NewQueries(db).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(testKlineOptions(storage))
	if err := q.DelKLines("1m", map[int32]bool{crypto.ID: true}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(db.read, []string{"bar_crypto_1m"}) || len(destructive(db)) != 0 {
		t.Fatalf("crypto delete read %v and executed %v", db.read, destructive(db))
	}

	// The stock sid holds most of bar_stock_1m: the rewrite starts, but the double cannot serve the source
	// snapshot, so verification fails before any CTAS / RENAME / DROP.
	db = newDB()
	q = storage.NewQueries(db).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(testKlineOptions(storage))
	err := q.DelKLines("1m", map[int32]bool{crypto.ID: true, stock.ID: true})
	if err == nil {
		t.Fatal("a rewrite whose source snapshot cannot be captured succeeded")
	}
	if !reflect.DeepEqual(db.read, []string{"bar_crypto_1m", "bar_stock_1m"}) {
		t.Fatalf("family tables read = %v", db.read)
	}
	if got := destructive(db); len(got) != 0 {
		t.Fatalf("destructive statements ran before the snapshot was verified: %v", got)
	}
	if db.tables["bar_stock_1m"][stock.ID] != 10 || db.tables["bar_crypto_1m"][crypto.ID] != 1 {
		t.Fatalf("rows changed: %v", db.tables)
	}

	// WAL still applying on the family table: the delete waits (polls) and gives up without touching it.
	db = newDB()
	db.lag["bar_stock_1m"] = 1 << 30
	storage.opts.Visibility.Poll = adjPollScript(3)
	q = storage.NewQueries(db).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(testKlineOptions(storage))
	if err := q.DelKLines("1m", map[int32]bool{stock.ID: true}); err == nil {
		t.Fatal("delete proceeded while the table's WAL was not applied")
	}
	if len(db.read) != 0 || len(destructive(db)) != 0 {
		t.Fatalf("delete read %v / executed %v before the WAL was applied", db.read, destructive(db))
	}

	// A sid the catalog no longer knows may live in any family: every family table is examined.
	db = newDB()
	q = storage.NewQueries(db).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(testKlineOptions(storage))
	if err := q.DelKLines("1m", map[int32]bool{600: true}); err == nil {
		// 600 holds most of bar_crypto_1m, so its rewrite is attempted and stops at the snapshot.
		t.Fatal("expected the crypto rewrite to stop at the snapshot")
	}
	db = newDB()
	delete(db.tables["bar_crypto_1m"], 600)
	db.tables["bar_crypto_1m"][crypto.ID] = 100
	q = storage.NewQueries(db).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(testKlineOptions(storage))
	if err := q.DelKLines("1m", map[int32]bool{777: true}); err != nil {
		t.Fatal(err)
	}
	if want := BarTables("1m"); !reflect.DeepEqual(db.read, want) {
		t.Fatalf("unknown sid examined %v, want every family table %v", db.read, want)
	}
}

// On TimescaleDB the delete is one statement per family table of the sids.
func TestDelKLinesPgDeletesFromFamilyTables(t *testing.T) {
	storage := testStorage(t, false)
	stock, future := barFamilyTestIns[BarFamilyStock], barFamilyTestIns[BarFamilyFuture]
	catalog := NewCatalog()
	catalog.Cache(stock)
	catalog.Cache(future)
	var stmts []string
	db := &visibilityDBStub{exec: func(sql string, _ ...interface{}) (pgconn.CommandTag, error) {
		stmts = append(stmts, sql)
		return pgconn.NewCommandTag("DELETE 1"), nil
	}}
	q := storage.NewQueries(db).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(testKlineOptions(storage))
	if err := q.DelKLines("5m", map[int32]bool{stock.ID: true, future.ID: true}); err != nil {
		t.Fatal(err)
	}
	want := []string{"DELETE FROM bar_stock_5m WHERE sid IN (12)", "DELETE FROM bar_future_5m WHERE sid IN (13)"}
	if !reflect.DeepEqual(stmts, want) {
		t.Fatalf("statements = %v, want %v", stmts, want)
	}
}
