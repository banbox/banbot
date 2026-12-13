package series

import (
	"context"
	"math"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

func TestBarSeriesStoreBindsTheTargetFamilyTable(t *testing.T) {
	info := NewKLineSeriesInfo("custom_metric", "1m", []orm.SeriesField{{Name: "metric_value", Type: "float"}})
	for name, ins := range ormtest.BarPeriphInstruments() {
		for _, quest := range []bool{false, true} {
			binding := resolveBarSeriesBinding(info, ins.BarFamily(), ArchiveDialect(quest))
			if want := "bar_" + name + "_1m"; binding.Table != want {
				t.Fatalf("%s: extension series bound to %s, want %s", name, binding.Table, want)
			}
			if wantTime := KLineSeriesTimeColumn(quest); binding.TimeColumn != wantTime {
				t.Fatalf("%s: time column %s, want %s", name, binding.TimeColumn, wantTime)
			}
			if sql := buildKLineSeriesUpdateSQL(binding); !strings.HasPrefix(sql, `UPDATE "bar_`+name+`_1m" SET "metric_value" = $1`) {
				t.Fatalf("%s: update does not target the family table: %s", name, sql)
			}
			if err := validateKLineSeriesTarget(info, ins); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		}
	}
	// a series bound to its own table is not redirected
	custom := &orm.SeriesInfo{Name: "x", TimeFrame: "1m", Binding: orm.SeriesBinding{Table: "my_table", TimeColumn: "ts", SIDColumn: "sid",
		Fields: []orm.SeriesField{{Name: "v", Type: "float"}}}}
	if got := resolveBarSeriesBinding(custom, orm.BarFamilyByName(orm.BarFamilyStock), ArchiveDialect(true)).Table; got != "my_table" {
		t.Fatalf("custom binding redirected to %s", got)
	}
}

func TestBarSeriesStoreColumnConflictsFollowTheFamily(t *testing.T) {
	ins := ormtest.BarPeriphInstruments()
	for _, c := range []struct {
		field    string
		conflict map[string]bool
	}{
		{"amount", map[string]bool{orm.BarFamilyStock: true, orm.BarFamilyFuture: true, orm.BarFamilyBond: true}},
		{"quote", map[string]bool{orm.BarFamilyCrypto: true}},
		{"trade_num", map[string]bool{orm.BarFamilyCrypto: true}},
		{"limit_up", map[string]bool{orm.BarFamilyStock: true, orm.BarFamilyBond: true}},
		{"yield", map[string]bool{orm.BarFamilyBond: true}},
		{"accrued", map[string]bool{orm.BarFamilyBond: true}},
		{"oi", map[string]bool{orm.BarFamilyFuture: true}},
		{"pre_settle", map[string]bool{orm.BarFamilyFuture: true}},
		{"my_factor", map[string]bool{}},
	} {
		info := NewKLineSeriesInfo("ext", "1m", []orm.SeriesField{{Name: c.field, Type: "float"}})
		if err := validateKLineSeriesInfo(info); err != nil {
			t.Fatalf("%s is no column of every family and must pass the target-free validation: %v", c.field, err)
		}
		for name, target := range ins {
			err := validateKLineSeriesTarget(info, target)
			if c.conflict[name] != (err != nil) {
				t.Fatalf("field %s on %s: conflict=%v, want %v (%v)", c.field, name, err != nil, c.conflict[name], err)
			}
			if err != nil && !strings.Contains(err.Short(), "conflicts with an existing table column") {
				t.Fatalf("unexpected error: %v", err)
			}
		}
	}
	// the OHLCV core conflicts on every family without a target
	for _, core := range []string{"open", "high", "low", "close", "volume"} {
		if err := validateKLineSeriesInfo(NewKLineSeriesInfo("ext", "1m", []orm.SeriesField{{Name: core, Type: "float"}})); err == nil {
			t.Fatalf("core column %s accepted as an extension", core)
		}
	}
}

func TestBarSeriesStoreEnsureAddsOnlyToFamiliesWithoutTheColumn(t *testing.T) {
	for _, quest := range []bool{false, true} {
		db := &storagetest.BarExecRecorder{}
		q := storagetest.TestStorage(t, quest).NewQueries(db)
		store := &KLineSeriesStore{Info: NewKLineSeriesInfo("ext", "1h", []orm.SeriesField{{Name: "amount", Type: "float"}, {Name: "my_factor", Type: "float"}})}
		if err := store.ensureAll(context.Background(), q); err != nil {
			t.Fatal(err)
		}
		got := strings.Join(db.Execs, "\n")
		for _, want := range []string{
			`ALTER TABLE "bar_crypto_1h" ADD COLUMN IF NOT EXISTS "amount"`, `ALTER TABLE "bar_fx_1h" ADD COLUMN IF NOT EXISTS "amount"`,
			`ALTER TABLE "bar_crypto_1h" ADD COLUMN IF NOT EXISTS "my_factor"`, `ALTER TABLE "bar_stock_1h" ADD COLUMN IF NOT EXISTS "my_factor"`,
			`ALTER TABLE "bar_future_1h" ADD COLUMN IF NOT EXISTS "my_factor"`, `ALTER TABLE "bar_fx_1h" ADD COLUMN IF NOT EXISTS "my_factor"`,
		} {
			if !strings.Contains(got, want) {
				t.Fatalf("quest=%v missing %q in\n%s", quest, want, got)
			}
		}
		for _, unwanted := range []string{`"bar_stock_1h" ADD COLUMN IF NOT EXISTS "amount"`, `"bar_future_1h" ADD COLUMN IF NOT EXISTS "amount"`} {
			if strings.Contains(got, unwanted) {
				t.Fatalf("quest=%v: family column re-added as an extension: %s", quest, unwanted)
			}
		}
	}
}

func TestBarProjectionSchemaReadsTheFamilyTable(t *testing.T) {
	stock := ormtest.BarPeriphInstruments()[orm.BarFamilyStock]
	var tables []any
	db := &storagetest.BarSchemaDB{Rows: func(args []any) [][]any {
		tables = append(tables, args...)
		rows := [][]any{{"sid", "integer", false}, {"time", "bigint", false}}
		for _, f := range stock.BarFamily().Fields {
			rows = append(rows, []any{f.Name, "double precision", !f.ZeroFill})
		}
		return append(rows, []any{"my_ext", "text", true})
	}}
	q := storage.NewWithStorage(db, &storage.Storage{})
	schema, err := On(q).ReadBarProjectionSchema(context.Background(), stock, "4h", nil)
	if err != nil {
		t.Fatal(err)
	}
	if schema.Table != "bar_stock_1h" || len(tables) != 1 || tables[0] != "bar_stock_1h" {
		t.Fatalf("schema read from %q (args %v), want bar_stock_1h", schema.Table, tables)
	}
	names := make([]string, len(schema.Fields))
	for i, f := range schema.Fields {
		names[i] = f.Name
	}
	// every stock column plus sid/time, sorted; no crypto-only column is demanded
	want := "amount,close,high,limit_down,limit_up,low,open,pre_close,sid,time,volume"
	if strings.Join(names, ",") != want {
		t.Fatalf("default projection = %s, want %s", strings.Join(names, ","), want)
	}
	// the legacy default field names of consumers resolve through the family: quote -> amount, the rest dropped
	schema, err = On(q).ReadBarProjectionSchema(context.Background(), stock, "1h", orm.DefaultKlineFields())
	if err != nil {
		t.Fatal(err)
	}
	names = names[:0]
	for _, f := range schema.Fields {
		names = append(names, f.Name)
	}
	if strings.Join(names, ",") != "amount,close,high,low,open,sid,time,volume" {
		t.Fatalf("legacy projection = %v", names)
	}
	if _, err = On(q).ReadBarProjectionSchema(context.Background(), stock, "1h", []string{"my_ext"}); err != nil {
		t.Fatalf("extension column of the family table rejected: %v", err)
	}
	if _, err = On(q).ReadBarProjectionSchema(context.Background(), stock, "1h", []string{"other_ext"}); err == nil {
		t.Fatal("column missing on bar_stock_1h admitted")
	}
	// without an instrument the default family is described
	tables = nil
	if schema, err = On(q).ReadBarProjectionSchema(context.Background(), nil, "1m", []string{"open"}); err != nil || schema.Table != "bar_crypto_1m" {
		t.Fatalf("default family schema = %+v err=%v", schema, err)
	}
}

func TestPhysicalKlineDigestCryptoRegression(t *testing.T) {
	rows := [][9]float64{{0, 1, 2, 0.5, 1.5, 10, 15, 4, 3}, {60000, 1.5, 2.5, 1, math.Copysign(0, -1), 0, 0, 0, 0}}
	collector := newPhysicalKlineCollector(0, 120000, 60000)
	for _, row := range rows {
		if err := collector.addRow(int64(row[0]), ormtest.CryptoFam, ormtest.PhysicalRowForTest(row[1], row[2], row[3], row[4], row[5], row[6], row[7], int64(row[8]))); err != nil {
			t.Fatal(err)
		}
	}
	_, _, count, missing, _, digest := collector.finish()
	if count != 2 || len(missing) != 0 || digest != ormtest.LegacyPhysicalDigest(rows) {
		t.Fatalf("crypto family digest changed: count=%d missing=%v digest=%s want=%s", count, missing, digest, ormtest.LegacyPhysicalDigest(rows))
	}
}

func TestPhysicalKlineCollectorHashesEveryFamilyColumn(t *testing.T) {
	core := map[string]any{"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0}
	for _, fam := range orm.BarFamilies() {
		digest := func(change func(map[string]any)) (string, error) {
			vals := map[string]any{}
			for k, v := range core {
				vals[k] = v
			}
			for _, f := range fam.Extra {
				if f.Type == "int" {
					vals[f.Name] = int64(7)
				} else {
					vals[f.Name] = 7.0
				}
			}
			if change != nil {
				change(vals)
			}
			collector := newPhysicalKlineCollector(0, 60000, 60000)
			if err := collector.addRow(0, fam, ormtest.PhysicalFamilyRow(fam, vals)); err != nil {
				return "", err
			}
			_, _, _, _, _, data := collector.finish()
			return data, nil
		}
		base, err := digest(nil)
		if err != nil {
			t.Fatalf("%s: %v", fam.Name, err)
		}
		for _, f := range fam.Fields {
			name := f.Name
			changed, err := digest(func(v map[string]any) {
				if f.Type == "int" {
					v[name] = int64(8)
				} else {
					v[name] = 8.0
				}
			})
			if err != nil || changed == base {
				t.Fatalf("%s.%s: a changed value is invisible to the digest (err=%v)", fam.Name, name, err)
			}
			null, err := digest(func(v map[string]any) { v[name] = nil })
			if ormtest.IsCoreBarColumn(name) {
				if err == nil {
					t.Fatalf("%s.%s: NULL OHLCV column accepted", fam.Name, name)
				}
				continue
			}
			zero, zeroErr := digest(func(v map[string]any) {
				if f.Type == "int" {
					v[name] = int64(0)
				} else {
					v[name] = 0.0
				}
			})
			if err != nil || zeroErr != nil || null == base || null == zero {
				t.Fatalf("%s.%s: NULL must hash apart from any value (err=%v/%v)", fam.Name, name, err, zeroErr)
			}
		}
	}
}

func TestSeriesRangeSourceClassifiesEveryFamilyTableAsKline(t *testing.T) {
	predicate := barTablesPredicate("tbl")
	for _, fam := range orm.BarFamilies() {
		for _, tf := range orm.StoredKlineTimeframes() {
			if !strings.Contains(predicate, "'"+fam.Table(tf)+"'") {
				t.Fatalf("%s is not classified as the kline source: %s", fam.Table(tf), predicate)
			}
		}
	}
	for _, other := range []string{"bar_un", "kline_", "LIKE", "funding_rate"} {
		if strings.Contains(predicate, other) {
			t.Fatalf("predicate matches more than the bar tables (%s): %s", other, predicate)
		}
	}
	where, params := buildSeriesRangeSummaryWhere(ListSeriesRangeSummariesArgs{Source: "kline", Table: "bar_stock_1d"})
	if !strings.Contains(where, "tbl = $1") || !strings.Contains(where, predicate) || len(params) != 1 || params[0] != "bar_stock_1d" {
		t.Fatalf("where=%s params=%v", where, params)
	}
}

func TestHistoricalCoverageFieldsFollowTheFamily(t *testing.T) {
	coverage := &config.HistoricalCoverageConfig{}
	stock, crypto := orm.BarFamilyByName(orm.BarFamilyStock), orm.BarFamilyByName(orm.BarFamilyCrypto)
	if err := validateHistoricalCoverageFields(coverage, nil, stock); err != nil {
		t.Fatalf("default stock projection rejected: %v", err)
	}
	if err := validateHistoricalCoverageFields(coverage, []string{"limit_up", "amount"}, stock); err != nil {
		t.Fatalf("stock columns rejected: %v", err)
	}
	if err := validateHistoricalCoverageFields(coverage, orm.DefaultKlineFields(), stock); err != nil {
		t.Fatalf("legacy default field names must resolve through the family: %v", err)
	}
	if err := validateHistoricalCoverageFields(coverage, []string{"limit_up"}, crypto); err == nil {
		t.Fatal("a stock column has no coverage proof on the crypto family")
	}
	if err := validateHistoricalCoverageFields(coverage, []string{"limit_up"}); err == nil {
		t.Fatal("without a family the default family applies")
	}
	if err := validateHistoricalCoverageFields(coverage, []string{"my_ext"}, stock); err == nil {
		t.Fatal("extension columns have no coverage proof")
	}
	if err := validateHistoricalCoverageFields(nil, []string{"my_ext"}, stock); err != nil {
		t.Fatalf("no coverage configured: %v", err)
	}
}

// The kline extension binding names a real bar table (never the retired kline_<tf>) and is resolved to the bar
// table of the target's family on both backends.
func TestKLineSeriesInfoBindingNamesRealBarTables(t *testing.T) {
	info := NewKLineSeriesInfo("ext", "1h", []orm.SeriesField{{Name: "metric", Type: "float"}})
	if !orm.IsBarTable(info.Binding.Table) || info.Binding.Table != orm.BarFamilyFor("", "").Table("1h") {
		t.Fatalf("binding table %q is not the default family bar table", info.Binding.Table)
	}
	for _, questDB := range []bool{false, true} {
		for _, fam := range orm.BarFamilyList {
			binding := resolveBarSeriesBinding(info, fam, ArchiveDialect(questDB))
			if binding.Table != fam.Table("1h") || !orm.IsBarTable(binding.Table) || strings.HasPrefix(binding.Table, storage.LegacyBarTablePrefix) {
				t.Fatalf("questdb=%v family %s resolved to %q", questDB, fam.Name, binding.Table)
			}
		}
	}
}
