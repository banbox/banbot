package series

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The legacy Kline boundary maps through the family in both directions.
func TestLegacyKlineMapsThroughFamily(t *testing.T) {
	bar := &banexg.Kline{Time: 60_000, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 10, Quote: 15, BuyVolume: 4, TradeNum: 3}
	want := map[string]map[string]any{
		orm.BarFamilyCrypto: {"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0, "quote": 15.0, "buy_volume": 4.0, "trade_num": int64(3)},
		orm.BarFamilyStock:  {"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0, "amount": 15.0},
		orm.BarFamilyFuture: {"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0, "amount": 15.0},
		orm.BarFamilyFX:     {"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0},
	}
	for name, ins := range ormtest.BarFamilyTestIns {
		fam := ins.BarFamily()
		if fam.Name != name {
			t.Fatalf("%s/%s is stored in %s, want %s", ins.Asset, ins.Kind, fam.Name, name)
		}
		row := orm.NewDataSeriesFromKline(ins, "1m", bar, nil, false, true)
		if !reflect.DeepEqual(row.Values, want[name]) {
			t.Fatalf("%s: values = %v, want %v", name, row.Values, want[name])
		}
		wantQuote := 15.0
		if fam.QuoteField() == "" {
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
		if col := fam.QuoteField(); col != "" {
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
	row := orm.NewDataSeriesFromKline(nil, "1m", bar, nil, false, true)
	if !reflect.DeepEqual(row.Values, want[orm.BarFamilyCrypto]) || row.QuoteValue() != 15 {
		t.Fatalf("default family values = %v", row.Values)
	}
}

// The QuestDB bulk insert names the family's columns and writes NULL / zero by the family data.
func TestQuestInsertUsesFamilyColumnsAndNulls(t *testing.T) {
	storage := storagetest.TestStorage(t, true)
	for name, ins := range ormtest.BarFamilyTestIns {
		fam := ins.BarFamily()
		var gotSQL string
		var gotArgs []any
		db := &ormtest.VisibilityDBStub{ExecX: func(sql string, args ...interface{}) (pgconn.CommandTag, error) {
			gotSQL, gotArgs = sql, args
			return pgconn.NewCommandTag("INSERT 0 1"), nil
		}}
		row := &orm.DataSeries{Sid: ins.ID, TimeMS: 60_000, Values: map[string]any{"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 3.0, "my_ext": 7.0}}
		if n, err := On(storage.NewQueries(db)).insertOHLCVRowsLocked(context.Background(), fam, "1m", []*orm.DataSeries{row}); err != nil || n != 1 {
			t.Fatalf("%s: insert n=%d err=%v", name, n, err)
		}
		cols := append([]string{"sid", "ts"}, fam.FieldNames()...)
		cols = append(cols, "my_ext")
		wantSQL := `insert into "` + fam.Table("1m") + `" (` + strings.Join(QuoteSeriesFields(cols), ", ") + `) values (`
		if !strings.HasPrefix(gotSQL, wantSQL) {
			t.Fatalf("%s: insert SQL = %s\nwant prefix %s", name, gotSQL, wantSQL)
		}
		if len(gotArgs) != len(cols) {
			t.Fatalf("%s: %d args for %d columns", name, len(gotArgs), len(cols))
		}
		for i, col := range cols[2:] {
			want := fam.WriteValue(row.Values, col)
			if !reflect.DeepEqual(gotArgs[i+2], want) {
				t.Fatalf("%s: column %s written as %#v, want %#v", name, col, gotArgs[i+2], want)
			}
			if field, ok := fam.Field(col); ok && i >= len(orm.OhlcvBarFields) && !field.ZeroFill && gotArgs[i+2] != nil {
				t.Fatalf("%s: missing column %s must be NULL", name, col)
			}
		}
		// The PostgreSQL COPY source yields the same columns and values.
		src := &seriesRowSource{rows: []*orm.DataSeries{row}, fam: fam, fields: fam.InsertColumns("time", []string{"my_ext"})[2:]}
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
	storage := storagetest.TestStorage(t, true)
	stock := ormtest.BarFamilyTestIns[orm.BarFamilyStock]
	catalog := ormCatalog.NewCatalog()
	catalog.Cache(stock)
	probe := func(suspended bool) (ormStorage.DBTX, *[]string) {
		var tables []string
		return ormtest.WalProbeDB{VisibilityDBStub: &ormtest.VisibilityDBStub{QueryRowX: func(sql string, args ...interface{}) pgx.Row {
			if strings.Contains(sql, "wal_tables()") {
				tables = append(tables, args[0].(string))
				return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
					*dest[0].(*int64), *dest[1].(*int64), *dest[2].(*bool) = 9, 4, suspended
					return nil
				}}
			}
			if !strings.Contains(sql, "FROM bar_stock_1m") {
				t.Fatalf("row probe does not read the family table: %s", sql)
			}
			return ormtest.VisibilityRowStub{ScanX: func(dest ...interface{}) error {
				*dest[0].(*bool) = false
				return nil
			}}
		}}}, &tables
	}
	storage.Opts.Visibility.Poll = ormtest.ScriptedPoll(3)
	db, tables := probe(false)
	q := ormCatalog.On(storage.NewQueries(db)).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage))
	err := waitForQuestKlineTimestampVisible(context.Background(), q, stock.ID, "1m", 60_000)
	if err == nil || err.Code != core.ErrTimeout {
		t.Fatalf("expected a visibility timeout, got %v", err)
	}
	if len(*tables) == 0 || (*tables)[0] != "bar_stock_1m" {
		t.Fatalf("WAL state probed for %v, want bar_stock_1m", *tables)
	}
	db, _ = probe(true)
	q = ormCatalog.On(storage.NewQueries(db)).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage))
	err = waitForQuestKlineTimestampVisible(context.Background(), q, stock.ID, "1m", 60_000)
	if err == nil || err.Code != core.ErrDbReadFail || !strings.Contains(err.Error(), "ALTER TABLE bar_stock_1m RESUME WAL") {
		t.Fatalf("suspended WAL of the family table is not reported: %v", err)
	}
	// A sid the catalog does not know is stored in the default family.
	if got := On(q).BarTable(999, "1m"); got != "bar_crypto_1m" {
		t.Fatalf("unknown sid resolves to %s", got)
	}
}

// DelKLines removes each sid from its own family table. A table is rewritten only after its source snapshot was
// captured and verified: when that fails nothing is created, renamed or dropped and the rows stay.
func TestDelKLinesRunsPerFamilyAndVerifiesBeforeSwap(t *testing.T) {
	storage := storagetest.TestStorage(t, true)
	stock, crypto := ormtest.BarFamilyTestIns[orm.BarFamilyStock], ormtest.BarFamilyTestIns[orm.BarFamilyCrypto]
	catalog := ormCatalog.NewCatalog()
	catalog.Cache(stock)
	catalog.Cache(crypto)
	newDB := func() *ormtest.BarDelDB {
		db := &ormtest.BarDelDB{MemQuestBarDB: ormtest.NewMemQuestBarDB()}
		for _, table := range orm.StoredBarTables() {
			db.Tables[table] = map[int32]int64{}
		}
		db.Tables["bar_stock_1m"] = map[int32]int64{stock.ID: 10, 500: 2}
		db.Tables["bar_crypto_1m"] = map[int32]int64{crypto.ID: 1, 600: 100}
		return db
	}
	destructive := func(db *ormtest.BarDelDB) []string {
		var out []string
		for _, sql := range db.Execs {
			upper := strings.ToUpper(strings.TrimSpace(sql))
			if strings.HasPrefix(upper, "CREATE") || strings.HasPrefix(upper, "RENAME") || strings.HasPrefix(upper, "DROP") {
				out = append(out, sql)
			}
		}
		return out
	}

	// A small share of a table's rows is removed too (readers do not consult sranges): the rewrite starts, and
	// stops before any destructive statement because the double cannot serve the source snapshot.
	db := newDB()
	q := ormCatalog.On(storage.NewQueries(db)).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage))
	if err := On(q).DelKLines(context.Background(), "1m", map[int32]bool{crypto.ID: true}); err == nil {
		t.Fatal("a delete of a small share was skipped")
	}
	if !reflect.DeepEqual(db.Read, []string{"bar_crypto_1m"}) || len(destructive(db)) != 0 {
		t.Fatalf("crypto delete read %v and executed %v", db.Read, destructive(db))
	}

	// The stock sid holds most of bar_stock_1m: the rewrite starts, but the double cannot serve the source
	// snapshot, so verification fails before any CTAS / RENAME / DROP.
	db = newDB()
	q = ormCatalog.On(storage.NewQueries(db)).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage))
	err := On(q).DelKLines(context.Background(), "1m", map[int32]bool{stock.ID: true})
	if err == nil {
		t.Fatal("a rewrite whose source snapshot cannot be captured succeeded")
	}
	if !reflect.DeepEqual(db.Read, []string{"bar_stock_1m"}) {
		t.Fatalf("family tables read = %v", db.Read)
	}
	if got := destructive(db); len(got) != 0 {
		t.Fatalf("destructive statements ran before the snapshot was verified: %v", got)
	}
	if db.Tables["bar_stock_1m"][stock.ID] != 10 || db.Tables["bar_crypto_1m"][crypto.ID] != 1 {
		t.Fatalf("rows changed: %v", db.Tables)
	}

	// WAL still applying on the family table: the delete waits (polls) and gives up without touching it.
	db = newDB()
	db.Lag["bar_stock_1m"] = 1 << 30
	storage.Opts.Visibility.Poll = ormtest.ScriptedPoll(3)
	q = ormCatalog.On(storage.NewQueries(db)).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage))
	if err := On(q).DelKLines(context.Background(), "1m", map[int32]bool{stock.ID: true}); err == nil {
		t.Fatal("delete proceeded while the table's WAL was not applied")
	}
	if len(db.Read) != 0 || len(destructive(db)) != 0 {
		t.Fatalf("delete read %v / executed %v before the WAL was applied", db.Read, destructive(db))
	}

	// A sid the catalog no longer knows may live in any family: every family table is examined.
	db = newDB()
	q = ormCatalog.On(storage.NewQueries(db)).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage))
	if err := On(q).DelKLines(context.Background(), "1m", map[int32]bool{600: true}); err == nil {
		// 600 holds most of bar_crypto_1m, so its rewrite is attempted and stops at the snapshot.
		t.Fatal("expected the crypto rewrite to stop at the snapshot")
	}
	db = newDB()
	delete(db.Tables["bar_crypto_1m"], 600)
	db.Tables["bar_crypto_1m"][crypto.ID] = 100
	q = ormCatalog.On(storage.NewQueries(db)).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage))
	if err := On(q).DelKLines(context.Background(), "1m", map[int32]bool{777: true}); err != nil {
		t.Fatal(err)
	}
	if want := orm.BarTables("1m"); !reflect.DeepEqual(db.Read, want) {
		t.Fatalf("unknown sid examined %v, want every family table %v", db.Read, want)
	}
}

// On TimescaleDB the delete is one statement per family table of the sids.
func TestDelKLinesPgDeletesFromFamilyTables(t *testing.T) {
	storage := storagetest.TestStorage(t, false)
	stock, future := ormtest.BarFamilyTestIns[orm.BarFamilyStock], ormtest.BarFamilyTestIns[orm.BarFamilyFuture]
	catalog := ormCatalog.NewCatalog()
	catalog.Cache(stock)
	catalog.Cache(future)
	var stmts []string
	db := &ormtest.VisibilityDBStub{ExecX: func(sql string, _ ...interface{}) (pgconn.CommandTag, error) {
		stmts = append(stmts, sql)
		return pgconn.NewCommandTag("DELETE 1"), nil
	}}
	q := ormCatalog.On(storage.NewQueries(db)).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(storagetest.TestKlineOptions(storage))
	if err := On(q).DelKLines(context.Background(), "5m", map[int32]bool{stock.ID: true, future.ID: true}); err != nil {
		t.Fatal(err)
	}
	want := []string{"DELETE FROM bar_stock_5m WHERE sid IN (12)", "DELETE FROM bar_future_5m WHERE sid IN (13)"}
	if !reflect.DeepEqual(stmts, want) {
		t.Fatalf("statements = %v, want %v", stmts, want)
	}
}
