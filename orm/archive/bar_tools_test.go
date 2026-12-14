package archive

import (
	"context"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/series/seriestest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banexg"
)

func TestArchiveSymbolBlockCarriesTheAssetMode(t *testing.T) {
	for name, ins := range ormtest.BarPeriphInstruments() {
		block := &ExSymbolBlock{Id: ins.ID, Exchange: ins.Scope, Asset: ins.Asset, Kind: ins.Kind, Inverse: ins.Inverse, Symbol: ins.Symbol}
		got := instrumentFromBlock(block)
		if got.Asset != ins.Asset || got.Kind != ins.Kind || got.Scope != ins.Scope || got.BarFamily().Name != name {
			t.Fatalf("%s: archive identity = asset %q kind %q family %s", name, got.Asset, got.Kind, got.BarFamily().Name)
		}
	}
	// archives written before asset/kind/inverse identify the contract form by the market type
	old := instrumentFromBlock(&ExSymbolBlock{Id: 1, Exchange: "binance", Market: banexg.MarketInverse, Symbol: "BTC/USD:BTC"})
	if old.Kind != orm.KindPerp || !old.Inverse || old.BarFamily().Name != orm.BarFamilyCrypto {
		t.Fatalf("legacy archive identity = %+v", old)
	}
}

func TestTransferColumnsAndRowsUseTheFamilyTable(t *testing.T) {
	ext := series.KlineSchemaField{Name: "my_ext", Type: "text", Nullability: "nullable"}
	for name, ins := range ormtest.BarPeriphInstruments() {
		fam := ins.BarFamily()
		db := &seriestest.BarTransferDB{Schema: map[string][]series.KlineSchemaField{fam.Table("1d"): seriestest.BarPgSchema(fam, ext)}}
		q := ormStorage.NewWithStorage(db, &ormStorage.Storage{})
		fields, err := transferColumns(context.Background(), q, fam, "1d")
		if err != nil {
			t.Fatal(err)
		}
		if len(db.Args) != 1 || db.Args[0][0] != "bar_"+name+"_1d" {
			t.Fatalf("%s: columns read from %v", name, db.Args)
		}
		var names []string
		for _, f := range fields {
			names = append(names, f.Name)
		}
		if want := append(fam.FieldNames(), "my_ext"); !reflect.DeepEqual(names, want) {
			t.Fatalf("%s: archive columns %v, want %v", name, names, want)
		}
		job := &ExportKlineJob{Instrument: ins, TimeFrame: "1d", StartMS: 1735689600000, StopMS: 1736294400000}
		if _, rowsErr := readTransferRows(context.Background(), q, job, fields, job.StartMS, 10); rowsErr != nil {
			t.Fatal(rowsErr)
		}
		last := db.Queries[len(db.Queries)-1]
		if !strings.Contains(last, ` FROM "bar_`+name+`_1d" WHERE sid=$1`) || strings.Contains(last, "kline_") {
			t.Fatalf("%s: rows read with %s", name, last)
		}
		for _, col := range names {
			if !strings.Contains(last, `"`+col+`"`) {
				t.Fatalf("%s: column %s is not exported: %s", name, col, last)
			}
		}
		if _, err = transferColumns(context.Background(), q, fam, "4h"); err == nil {
			t.Fatal("an aggregated timeframe has no table to archive")
		}
	}
}

func TestTransferImportWritesTheFamilyTablePerFamily(t *testing.T) {
	const day = int64(86400000)
	start := int64(1735689600000)
	ext := series.KlineSchemaField{Name: "my_ext", Type: "text", Nullability: "nullable"}
	catalog := catalogtest.BarPeriphCatalog(t)
	for name, ins := range ormtest.BarPeriphInstruments() {
		fam := ins.BarFamily()
		fields := seriestest.BarPgSchema(fam, ext)
		nulls := ormtest.BarNullableColumns(fam)
		rows := []*orm.DataSeries{
			{TimeMS: start, EndMS: start + day, Values: ormtest.BarArchiveValues(fam, 10)},
			{TimeMS: start + day, EndMS: start + 2*day, Values: ormtest.BarArchiveValues(fam, 11, nulls...)},
		}
		block := &KlineBlock{ExsId: 1, Timeframe: "1d"}
		if err := encodeTransferBlock(block, fields, rows, series.ArchiveDialect(false)); err != nil {
			t.Fatal(err)
		}
		// the target table of this family has no extension column yet; the tables of the other families are
		// never consulted
		db := &seriestest.BarTransferDB{Schema: map[string][]series.KlineSchemaField{fam.Table("1d"): seriestest.BarPgSchema(fam)}}
		storage := &ormStorage.Storage{}
		q := ormCatalog.On(ormStorage.NewWithStorage(db, storage)).WithSeriesCatalog(catalog).
			WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{Storage: storage, ClockValid: true, NowMS: start + 30*day})
		if err := importKlines(q, context.Background(), ins.ID, block); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		table := "bar_" + name + "_1d"
		for _, args := range db.Args {
			if len(args) > 0 && args[0] != table {
				t.Fatalf("%s: import inspected table %v", name, args[0])
			}
		}
		alter := `ALTER TABLE "` + table + `" ADD COLUMN IF NOT EXISTS "my_ext" text`
		if !ormtest.SlicesContain(db.Execs, alter) {
			t.Fatalf("%s: extension column was not added to the family table: %v", name, db.Execs)
		}
		for _, sql := range db.Execs {
			if strings.HasPrefix(sql, "ALTER TABLE") && sql != alter {
				t.Fatalf("%s: unexpected schema change %s", name, sql)
			}
		}
		if len(db.Copies) != 1 || db.Copies[0].Table != table || len(db.Copies[0].Rows) != 2 {
			t.Fatalf("%s: rows copied to %+v", name, db.Copies)
		}
		cp := db.Copies[0]
		if want := append(append([]string{"sid", "time"}, fam.FieldNames()...), "my_ext"); !reflect.DeepEqual(cp.Cols, want) {
			t.Fatalf("%s: copy columns %v, want %v", name, cp.Cols, want)
		}
		for r, row := range cp.Rows {
			if row[0] != ins.ID || row[1] != rows[r].TimeMS {
				t.Fatalf("%s: row key %v", name, row[:2])
			}
			for i, col := range cp.Cols[2:] {
				if !reflect.DeepEqual(row[i+2], rows[r].Values[col]) {
					t.Fatalf("%s row %d: column %s = %#v, want %#v", name, r, col, row[i+2], rows[r].Values[col])
				}
			}
		}
		for _, col := range nulls {
			for i, c := range cp.Cols {
				if c == col && cp.Rows[1][i] != nil {
					t.Fatalf("%s: NULL of %s was written as %#v", name, col, cp.Rows[1][i])
				}
			}
		}
	}
}

func TestTransferLegacyBlockFitsTheTargetFamily(t *testing.T) {
	catalog := catalogtest.BarPeriphCatalog(t)
	for name, ins := range ormtest.BarPeriphInstruments() {
		fam := ins.BarFamily()
		db := &seriestest.BarTransferDB{Schema: map[string][]series.KlineSchemaField{fam.Table("1d"): seriestest.BarPgSchema(fam)}}
		storage := &ormStorage.Storage{}
		q := ormCatalog.On(ormStorage.NewWithStorage(db, storage)).WithSeriesCatalog(catalog).
			WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{Storage: storage, ClockValid: true, NowMS: 1736294400000})
		if err := importKlines(q, context.Background(), ins.ID, transferLegacyBlock()); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(db.Copies) != 1 || db.Copies[0].Table != fam.Table("1d") {
			t.Fatalf("%s: legacy block copied to %+v", name, db.Copies)
		}
		cp := db.Copies[0]
		if want := append([]string{"sid", "time"}, fam.FieldNames()...); !reflect.DeepEqual(cp.Cols, want) {
			t.Fatalf("%s: legacy block columns %v, want the family columns %v", name, cp.Cols, want)
		}
		for i, col := range cp.Cols {
			field, isField := fam.Field(col)
			if !isField {
				continue
			}
			got := cp.Rows[0][i]
			switch {
			case col == "buy_volume":
				if got != 1.0 {
					t.Fatalf("%s: legacy info member lost: %#v", name, got)
				}
			case field.ZeroFill:
				if got != float64(0) && got != int64(0) {
					t.Fatalf("%s.%s: missing ZeroFill column written as %#v", name, col, got)
				}
			case !ormtest.IsCoreBarColumn(col):
				if got != nil {
					t.Fatalf("%s.%s: column the archive does not carry written as %#v, want NULL", name, col, got)
				}
			}
		}
		for _, sql := range db.Execs {
			if strings.HasPrefix(sql, "ALTER TABLE") {
				t.Fatalf("%s: a legacy block must not add columns: %s", name, sql)
			}
		}
	}
}

func TestRealDBQuestBarArchiveRoundTrip(t *testing.T) {
	storage, dataDir := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBBarArchiveRoundTrip(t, storage, dataDir)
}

func TestRealDBTimescaleBarArchiveRoundTrip(t *testing.T) {
	storage, dataDir := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescale")
	realDBBarArchiveRoundTrip(t, storage, dataDir)
}

// realDBBarArchiveRoundTrip writes bars of one instrument per family (every column, NULLs in the nullable ones),
// adds an extension column to that family's table only, exports them through the archive writer and imports the
// archive into a second instrument of the same family, then compares what the database returns for both.
func realDBBarArchiveRoundTrip(t *testing.T, storage *ormStorage.Storage, dataDir string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	run := ormtest.RealDBRunID()
	scope := "bar" + run
	allocator := ormCatalog.NewSIDAllocatorForStorage(storage.Identity(), dataDir)
	catalog := ormCatalog.NewCatalogWithStorage(storage, allocator, scope)
	if err := ormCatalog.BindExSymbolRecoveryDir(catalog, dataDir); err != nil {
		t.Fatal(err)
	}
	var adds []*orm.Instrument
	for _, fam := range orm.BarFamilies() {
		base := ormtest.BarPeriphInstruments()[fam.Name]
		for _, suffix := range []string{"A", "B"} {
			ins := base.Clone()
			ins.ID, ins.Scope, ins.Symbol = 0, scope, base.Symbol+suffix
			adds = append(adds, ins)
		}
	}
	if err := catalog.EnsureInstruments(context.Background(), adds); err != nil {
		t.Fatalf("EnsureInstruments: %v", err)
	}
	const tf = "1d"
	const day = int64(86400000)
	start := int64(1735689600000)
	q0, conn, err := storage.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	q := ormCatalog.On(q0).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{Storage: storage, ClockValid: true, NowMS: start + 400*day})
	columnsOf := func(fam *orm.BarFamily) []string {
		fields, colErr := transferColumns(ctx, q, fam, tf)
		if colErr != nil {
			t.Fatal(colErr)
		}
		names := make([]string, len(fields))
		for i, f := range fields {
			names[i] = f.Name
		}
		return names
	}
	readAll := func(ins *orm.Instrument) ([]series.KlineSchemaField, []*orm.DataSeries) {
		fields, colErr := transferColumns(ctx, q, ins.BarFamily(), tf)
		if colErr != nil {
			t.Fatal(colErr)
		}
		job := &ExportKlineJob{Instrument: ins, TimeFrame: tf, StartMS: start, StopMS: start + 10*day}
		var rows []*orm.DataSeries
		// QuestDB applies WAL writes asynchronously: wait for the expected rows instead of trusting one read
		deadline := time.Now().Add(30 * time.Second)
		for {
			got, readErr := readTransferRows(ctx, q, job, fields, start, 100)
			if readErr != nil {
				t.Fatal(readErr)
			}
			rows = got
			if len(rows) >= 3 || time.Now().After(deadline) {
				return fields, rows
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	for _, fam := range orm.BarFamilies() {
		src := catalog.Get(scope, ormtest.BarPeriphInstruments()[fam.Name].Symbol+"A")
		dst := catalog.Get(scope, ormtest.BarPeriphInstruments()[fam.Name].Symbol+"B")
		if src == nil || dst == nil || src.BarFamily() != fam || dst.BarFamily() != fam {
			t.Fatalf("%s: instruments were not stored in the family: %+v %+v", fam.Name, src, dst)
		}
		// One extension column per family, stable across runs: the shared test database keeps its columns.
		extCol := "ext_" + fam.Name
		nulls := ormtest.BarNullableColumns(fam)
		want := []map[string]any{ormtest.BarArchiveValues(fam, 10), ormtest.BarArchiveValues(fam, 11, nulls...), ormtest.BarArchiveValues(fam, 12)}
		// bars are written without the extension column, which is added through the extension store
		var bars []*orm.DataSeries
		var extRows []*orm.DataRecord
		for i, values := range want {
			ts := start + int64(i)*day
			if i == 2 {
				ts += day // a gap: the third bar is two days after the second
			}
			bar := map[string]any{}
			for k, v := range values {
				if k != "my_ext" {
					bar[k] = v
				}
			}
			delete(values, "my_ext")
			values[extCol] = "note"
			if i == 1 {
				values[extCol] = nil
			}
			bars = append(bars, &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: src.ID, TimeFrame: tf, TimeMS: ts, EndMS: ts + day, Closed: true, Values: bar, Ins: src})
			extRows = append(extRows, &orm.DataRecord{Sid: src.ID, TimeMS: ts, Values: map[string]any{extCol: values[extCol]}})
		}
		if n, insErr := series.On(q).Insert(ctx, series.InsertRequest{TimeFrame: tf, Sid: src.ID, Rows: bars}); insErr != nil || n != 3 {
			t.Fatalf("%s: insert bars: n=%d err=%v", fam.Name, n, insErr)
		}
		if _, got := readAll(src); len(got) != 3 {
			t.Fatalf("%s: %d bars visible after insert, want 3", fam.Name, len(got))
		}
		store := series.NewKLineSeriesStoreWithStorage(series.NewKLineSeriesInfo("ext", tf, []orm.SeriesField{{Name: extCol, Type: "string"}}), storage)
		if wErr := store.Write(ctx, src, extRows); wErr != nil {
			t.Fatalf("%s: write extension column: %v", fam.Name, wErr)
		}
		// a repeated ensure of existing columns is a no-op on both backends (QuestDB rejects the bare ALTER)
		for range 2 {
			if eErr := store.EnsureFor(ctx, src); eErr != nil {
				t.Fatalf("%s: repeated ensure: %v", fam.Name, eErr)
			}
		}
		if extRead, rErr := store.Read(ctx, src, start, start+10*day, 0); rErr != nil {
			t.Fatalf("%s: read extension column: %v", fam.Name, rErr)
		} else if storage.IsQuestDB() {
			// QuestDB serves extension reads inside the recorded sranges only; none was recorded here
			if len(extRead) != 0 {
				t.Fatalf("%s: %d extension rows outside any recorded range", fam.Name, len(extRead))
			}
		} else if len(extRead) != 3 || extRead[0].Values[extCol] != "note" || extRead[1].Values[extCol] != nil {
			t.Fatalf("%s: extension rows %+v", fam.Name, extRead)
		}
		// the extension column exists on this family's table and on no other family's table
		for _, other := range orm.BarFamilies() {
			has := ormtest.SlicesContain(columnsOf(other), extCol)
			if has != (other == fam) {
				t.Fatalf("after writing %s: extension column on %s = %v", fam.Table(tf), other.Table(tf), has)
			}
		}

		// export -> archive file -> import into the second instrument
		prg := cliui.NewPrgBar(1, "test")
		job := &ExportKlineJob{Instrument: src, TimeFrame: tf, StartMS: start, StopMS: start + 10*day}
		file, expErr := exportKlines(q, ctx, job, t.TempDir(), nil, prg)
		prg.Close()
		if expErr != nil || file == nil {
			t.Fatalf("%s: export: %v", fam.Name, expErr)
		}
		if _, seekErr := file.Seek(0, 0); seekErr != nil {
			t.Fatal(seekErr)
		}
		imported := 0
		for {
			var block KlineBlock
			if readErr := readProtoMessage(file, &block); readErr != nil {
				t.Fatal(readErr)
			}
			if len(block.Series) == 0 {
				break
			}
			if block.ExsId != src.ID {
				t.Fatalf("%s: archive block of sid %d", fam.Name, block.ExsId)
			}
			if impErr := importKlines(q, ctx, dst.ID, &block); impErr != nil {
				t.Fatalf("%s: import: %v", fam.Name, impErr)
			}
			imported++
		}
		_ = file.Close()
		_ = os.Remove(file.Name())
		if imported == 0 {
			t.Fatalf("%s: the archive holds no block", fam.Name)
		}
		if !storage.IsQuestDB() && src.Calendar().Full() {
			manifest, mErr := series.On(q).InspectPhysicalKlineCoverage(ctx, dst, tf, start, start+2*day)
			if mErr != nil || manifest.Family != fam.Name || manifest.Table != fam.Table(tf) || manifest.RowCount != 2 || !manifest.Complete {
				t.Fatalf("%s: physical manifest %+v err=%v", fam.Name, manifest, mErr)
			}
		}
		fields, got := readAll(dst)
		if len(got) != 3 {
			t.Fatalf("%s: %d imported bars visible, want 3", fam.Name, len(got))
		}
		if len(fields) < len(fam.Fields)+1 {
			t.Fatalf("%s: table columns %v", fam.Name, fields)
		}
		for i, row := range got {
			if row.TimeMS != bars[i].TimeMS {
				t.Fatalf("%s row %d: time %d, want %d", fam.Name, i, row.TimeMS, bars[i].TimeMS)
			}
			for col, wantVal := range want[i] {
				gotVal, present := row.Values[col]
				if !present {
					t.Fatalf("%s row %d: column %s missing from the read (NULL must be a present key)", fam.Name, i, col)
				}
				if !reflect.DeepEqual(gotVal, wantVal) {
					t.Fatalf("%s row %d: %s = %#v, want %#v", fam.Name, i, col, gotVal, wantVal)
				}
			}
		}
	}
}
