package orm

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// barPeriphInstruments is one instrument per bar family (sid 101..104) plus a default-family one without an asset.
func barPeriphInstruments() map[string]*Instrument {
	return map[string]*Instrument{
		BarFamilyCrypto: {ID: 101, Scope: "cex", Symbol: "BTC/USDT:USDT", Asset: banexg.AssetCrypto, Kind: KindPerp},
		BarFamilyStock:  {ID: 102, Scope: "XSHG", Symbol: "600519.SH", Asset: banexg.AssetStock, Kind: KindSpot},
		BarFamilyFuture: {ID: 103, Scope: "XSGE", Symbol: "rb2610.SHF", Asset: banexg.AssetFuture, Kind: KindFuture},
		BarFamilyBond:   {ID: 105, Scope: "XSHG", Symbol: "019547.SH", Asset: banexg.AssetBond, Kind: KindSpot},
		BarFamilyFX:     {ID: 104, Scope: "fxv", Symbol: "EUR/USD", Asset: banexg.AssetForex, Kind: KindSpot},
	}
}

func barPeriphCatalog(t *testing.T) *Catalog {
	t.Helper()
	items := make([]*Instrument, 0, 4)
	for _, fam := range BarFamilies() {
		items = append(items, barPeriphInstruments()[fam.Name])
	}
	c := NewCatalog()
	if err := c.SetInstruments(items); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestBarSeriesStoreBindsTheTargetFamilyTable(t *testing.T) {
	info := NewKLineSeriesInfo("custom_metric", "1m", []SeriesField{{Name: "metric_value", Type: "float"}})
	for name, ins := range barPeriphInstruments() {
		for _, quest := range []bool{false, true} {
			binding := resolveBarSeriesBinding(info, ins.BarFamily(), archiveDialect(quest))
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
	custom := &SeriesInfo{Name: "x", TimeFrame: "1m", Binding: SeriesBinding{Table: "my_table", TimeColumn: "ts", SIDColumn: "sid",
		Fields: []SeriesField{{Name: "v", Type: "float"}}}}
	if got := resolveBarSeriesBinding(custom, BarFamilyByName(BarFamilyStock), archiveDialect(true)).Table; got != "my_table" {
		t.Fatalf("custom binding redirected to %s", got)
	}
}

func TestBarSeriesStoreColumnConflictsFollowTheFamily(t *testing.T) {
	ins := barPeriphInstruments()
	for _, c := range []struct {
		field    string
		conflict map[string]bool
	}{
		{"amount", map[string]bool{BarFamilyStock: true, BarFamilyFuture: true, BarFamilyBond: true}},
		{"quote", map[string]bool{BarFamilyCrypto: true}},
		{"trade_num", map[string]bool{BarFamilyCrypto: true}},
		{"limit_up", map[string]bool{BarFamilyStock: true, BarFamilyBond: true}},
		{"yield", map[string]bool{BarFamilyBond: true}},
		{"accrued", map[string]bool{BarFamilyBond: true}},
		{"oi", map[string]bool{BarFamilyFuture: true}},
		{"pre_settle", map[string]bool{BarFamilyFuture: true}},
		{"my_factor", map[string]bool{}},
	} {
		info := NewKLineSeriesInfo("ext", "1m", []SeriesField{{Name: c.field, Type: "float"}})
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
		if err := validateKLineSeriesInfo(NewKLineSeriesInfo("ext", "1m", []SeriesField{{Name: core, Type: "float"}})); err == nil {
			t.Fatalf("core column %s accepted as an extension", core)
		}
	}
}

type barExecRecorder struct {
	DBTX
	execs []string
}

func (d *barExecRecorder) Query(context.Context, string, ...interface{}) (pgx.Rows, error) {
	return newInterfaceRows([][]any{{"sid", "INT", false, false}, {"ts", "TIMESTAMP", false, true}}), nil
}

func (d *barExecRecorder) Exec(_ context.Context, sql string, _ ...interface{}) (pgconn.CommandTag, error) {
	d.execs = append(d.execs, sql)
	return pgconn.CommandTag{}, nil
}

func TestBarSeriesStoreEnsureAddsOnlyToFamiliesWithoutTheColumn(t *testing.T) {
	for _, quest := range []bool{false, true} {
		db := &barExecRecorder{}
		q := testStorage(t, quest).NewQueries(db)
		store := &KLineSeriesStore{Info: NewKLineSeriesInfo("ext", "1h", []SeriesField{{Name: "amount", Type: "float"}, {Name: "my_factor", Type: "float"}})}
		if err := store.ensureAll(context.Background(), q); err != nil {
			t.Fatal(err)
		}
		got := strings.Join(db.execs, "\n")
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
	stock := barPeriphInstruments()[BarFamilyStock]
	var tables []any
	db := &barSchemaDB{rows: func(args []any) [][]any {
		tables = append(tables, args...)
		rows := [][]any{{"sid", "integer", false}, {"time", "bigint", false}}
		for _, f := range stock.BarFamily().Fields {
			rows = append(rows, []any{f.Name, "double precision", !f.ZeroFill})
		}
		return append(rows, []any{"my_ext", "text", true})
	}}
	q := NewWithStorage(db, &Storage{})
	schema, err := q.ReadBarProjectionSchema(context.Background(), stock, "4h", nil)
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
	schema, err = q.ReadBarProjectionSchema(context.Background(), stock, "1h", DefaultKlineFields())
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
	if _, err = q.ReadBarProjectionSchema(context.Background(), stock, "1h", []string{"my_ext"}); err != nil {
		t.Fatalf("extension column of the family table rejected: %v", err)
	}
	if _, err = q.ReadBarProjectionSchema(context.Background(), stock, "1h", []string{"other_ext"}); err == nil {
		t.Fatal("column missing on bar_stock_1h admitted")
	}
	// without an instrument the default family is described
	tables = nil
	if schema, err = q.ReadBarProjectionSchema(context.Background(), nil, "1m", []string{"open"}); err != nil || schema.Table != "bar_crypto_1m" {
		t.Fatalf("default family schema = %+v err=%v", schema, err)
	}
}

type barSchemaDB struct {
	DBTX
	rows func(args []any) [][]any
}

func (d *barSchemaDB) Query(_ context.Context, _ string, args ...interface{}) (pgx.Rows, error) {
	return newInterfaceRows(d.rows(args)), nil
}

// legacyPhysicalDigest is the data digest the manifest produced for the fixed crypto column list.
func legacyPhysicalDigest(rows [][9]float64) string {
	hasher := sha256.New()
	_, _ = hasher.Write([]byte("banbot-physical-kline-data-v1\x00"))
	var encoded [8]byte
	for _, row := range rows {
		binary.BigEndian.PutUint64(encoded[:], uint64(int64(row[0])))
		_, _ = hasher.Write(encoded[:])
		for _, value := range row[1:8] {
			if value == 0 {
				value = 0
			}
			binary.BigEndian.PutUint64(encoded[:], math.Float64bits(value))
			_, _ = hasher.Write(encoded[:])
		}
		binary.BigEndian.PutUint64(encoded[:], uint64(int64(row[8])))
		_, _ = hasher.Write(encoded[:])
	}
	return hex.EncodeToString(hasher.Sum(nil))
}

func TestPhysicalKlineDigestCryptoRegression(t *testing.T) {
	rows := [][9]float64{{0, 1, 2, 0.5, 1.5, 10, 15, 4, 3}, {60000, 1.5, 2.5, 1, math.Copysign(0, -1), 0, 0, 0, 0}}
	collector := newPhysicalKlineCollector(0, 120000, 60000)
	for _, row := range rows {
		if err := collector.addRow(int64(row[0]), cryptoFam, physicalRowForTest(row[1], row[2], row[3], row[4], row[5], row[6], row[7], int64(row[8]))); err != nil {
			t.Fatal(err)
		}
	}
	_, _, count, missing, _, digest := collector.finish()
	if count != 2 || len(missing) != 0 || digest != legacyPhysicalDigest(rows) {
		t.Fatalf("crypto family digest changed: count=%d missing=%v digest=%s want=%s", count, missing, digest, legacyPhysicalDigest(rows))
	}
}

func physicalFamilyRow(fam *BarFamily, vals map[string]any) []any {
	out := make([]any, len(fam.Fields))
	for i, f := range fam.Fields {
		val, ok := vals[f.Name]
		if f.Type == "int" {
			var p *int64
			if ok && val != nil {
				v := val.(int64)
				p = &v
			}
			out[i] = p
			continue
		}
		var p *float64
		if ok && val != nil {
			v := val.(float64)
			p = &v
		}
		out[i] = p
	}
	return out
}

func TestPhysicalKlineCollectorHashesEveryFamilyColumn(t *testing.T) {
	core := map[string]any{"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 10.0}
	for _, fam := range BarFamilies() {
		digest := func(change func(map[string]any)) (string, error) {
			vals := map[string]any{}
			for k, v := range core {
				vals[k] = v
			}
			for _, f := range fam.extra {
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
			if err := collector.addRow(0, fam, physicalFamilyRow(fam, vals)); err != nil {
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
			if isCoreBarColumn(name) {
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

func isCoreBarColumn(name string) bool {
	for _, f := range ohlcvBarFields {
		if f.Name == name {
			return true
		}
	}
	return false
}

func TestSeriesRangeSourceClassifiesEveryFamilyTableAsKline(t *testing.T) {
	predicate := barTablesPredicate("tbl")
	for _, fam := range BarFamilies() {
		for _, tf := range StoredKlineTimeframes() {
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

func TestVerifyMatchesOnlyTheInstrumentFamilyTable(t *testing.T) {
	for name, ins := range barPeriphInstruments() {
		for _, fam := range BarFamilies() {
			got := verifyTableMatches(fam.Table("1h"), verifyKlineSource, ins.BarTable("1h"))
			if got != (fam.Name == name) {
				t.Fatalf("%s instrument, sranges of %s: matched=%v", name, fam.Table("1h"), got)
			}
		}
		if verifyTableMatches("kline_1h", verifyKlineSource, ins.BarTable("1h")) {
			t.Fatal("a kline_* sranges row is still verified")
		}
	}
	if !verifyTableMatches("mark_1h", "mark", "bar_crypto_1h") || verifyTableMatches("bar_stock_1h", "mark", "bar_stock_1h") {
		t.Fatal("non-kline sources must keep the prefix match")
	}
	if verifyTablePrefix("kline") != "bar" || verifyTablePrefix("mark") != "mark" {
		t.Fatal("unexpected sranges prefix of a verify source")
	}
}

func TestHistoricalCoverageFieldsFollowTheFamily(t *testing.T) {
	coverage := &config.HistoricalCoverageConfig{}
	stock, crypto := BarFamilyByName(BarFamilyStock), BarFamilyByName(BarFamilyCrypto)
	if err := validateHistoricalCoverageFields(coverage, nil, stock); err != nil {
		t.Fatalf("default stock projection rejected: %v", err)
	}
	if err := validateHistoricalCoverageFields(coverage, []string{"limit_up", "amount"}, stock); err != nil {
		t.Fatalf("stock columns rejected: %v", err)
	}
	if err := validateHistoricalCoverageFields(coverage, DefaultKlineFields(), stock); err != nil {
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
	info := NewKLineSeriesInfo("ext", "1h", []SeriesField{{Name: "metric", Type: "float"}})
	if !IsBarTable(info.Binding.Table) || info.Binding.Table != BarFamilyFor("", "").Table("1h") {
		t.Fatalf("binding table %q is not the default family bar table", info.Binding.Table)
	}
	for _, questDB := range []bool{false, true} {
		for _, fam := range barFamilies {
			binding := resolveBarSeriesBinding(info, fam, archiveDialect(questDB))
			if binding.Table != fam.Table("1h") || !IsBarTable(binding.Table) || strings.HasPrefix(binding.Table, legacyBarTablePrefix) {
				t.Fatalf("questdb=%v family %s resolved to %q", questDB, fam.Name, binding.Table)
			}
		}
	}
}
