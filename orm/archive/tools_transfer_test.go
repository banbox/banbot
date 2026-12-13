package archive

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/series/seriestest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banbot/pkg/cliui"
)

func TestTransferExportNeedsNoExchangeAdapter(t *testing.T) {
	db := &storagetest.TransferReadDB{}
	q := ormStorage.NewWithStorage(db, &ormStorage.Storage{})
	p := cliui.NewPrgBar(1, "test")
	defer p.Close()
	f, err := exportKlines(q, context.Background(), &ExportKlineJob{Instrument: &orm.Instrument{ID: 1, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"}, TimeFrame: "1d", StartMS: 1735689600000, StopMS: 1736294400000}, t.TempDir(), nil, p)
	if f != nil {
		defer f.Close()
	}
	if err != nil {
		t.Fatalf("offline physical export rejected before reading rows: %v", err)
	}
}

func TestTransferImportFailureDoesNotHangWorkers(t *testing.T) {
	dir := t.TempDir()
	f, err := os.Create(filepath.Join(dir, "exInfo1.dat"))
	if err != nil {
		t.Fatal(err)
	}
	if e := dumpProto(&EXInfo{Symbols: []*ExSymbolBlock{{Id: 1, Exchange: "binance", Market: "linear", Symbol: "BTC/USDT:USDT"}}}, f); e != nil {
		t.Fatal(e)
	}
	f.Close()
	for _, name := range []string{"kline1.dat", "kline2.dat", "kline3.dat"} {
		file, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := dumpProto(transferLegacyBlock(), file); err != nil {
			t.Fatal(err)
		}
		file.Close()
	}
	symbols := catalog.NewCatalog()
	if err := symbols.SetInstruments([]*orm.Instrument{{ID: 9, Scope: "binance", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"}}); err != nil {
		t.Fatal(err)
	}
	done := make(chan bool, 1)
	go func() {
		e := ImportDataWithDeps(dir, 1, KDataTransferDeps{Context: context.Background(), Storage: &ormStorage.Storage{}, Symbols: symbols, KlineOptions: &ormStorage.KlineRuntimeOptions{}}, nil)
		done <- e != nil && strings.Contains(e.Error(), "storage pool is not configured")
	}()
	select {
	case failed := <-done:
		if !failed {
			t.Fatal("missing storage succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("import worker waits forever after cancellation")
	}
}

func transferLegacyBlock() *KlineBlock {
	return &KlineBlock{ExsId: 1, Timeframe: "1d", Start: 1735689600000, End: 1735776000000, Open: []float64{1}, High: []float64{2}, Low: []float64{0.5}, Close: []float64{1.5}, Volume: []float64{3}, Info: []float64{1}}
}

func TestTransferGenericRowsRoundTrip(t *testing.T) {
	fields := []series.KlineSchemaField{{Name: "open", Type: "double precision"}, {Name: "high", Type: "double precision"}, {Name: "low", Type: "double precision"}, {Name: "close", Type: "double precision"}, {Name: "volume", Type: "double precision"}, {Name: "quote", Type: "double precision"}, {Name: "buy_volume", Type: "double precision"}, {Name: "trade_num", Type: "bigint"}, {Name: "custom", Type: "text"}, {Name: "flag", Type: "boolean"}, {Name: "nullable", Type: "bigint"}, {Name: "json", Type: "jsonb"}}
	values := map[string]any{"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 3.0, "quote": 1234.5, "buy_volume": 1.25, "trade_num": int64(9007199254740993), "custom": "中文", "flag": false, "nullable": nil, "json": map[string]any{"nested": []any{nil, true, "x"}}}
	rows := []*orm.DataSeries{{TimeMS: 1735689600000, EndMS: 1735776000000, Values: values}, {TimeMS: 1735862400000, EndMS: 1735948800000, Values: values}}
	block := &KlineBlock{ExsId: 1, Timeframe: "1d"}
	if err := encodeTransferBlock(block, fields, rows, series.ArchiveDialect(false)); err != nil {
		t.Fatal(err)
	}
	file, err := os.CreateTemp(t.TempDir(), "block")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err := dumpProto(block, file); err != nil {
		t.Fatal(err)
	}
	file.Seek(0, 0)
	var wire KlineBlock
	if err := readProtoMessage(file, &wire); err != nil {
		t.Fatal(err)
	}
	got, schema, _, err := decodeTransferBlock(&wire, 10001)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Sid != 10001 || got[1].TimeMS != rows[1].TimeMS || !reflect.DeepEqual(got[0].Values, values) || !reflect.DeepEqual(schema, fields) {
		t.Fatalf("typed fields/NULLs/gaps/remap lost: %+v", got)
	}
}

func TestTransferImportUsesGenericTransactionalWriter(t *testing.T) {
	fields := []series.KlineSchemaField{{Name: "open", Type: "double precision"}, {Name: "high", Type: "double precision"}, {Name: "low", Type: "double precision"}, {Name: "close", Type: "double precision"}, {Name: "volume", Type: "double precision"}, {Name: "quote", Type: "double precision"}, {Name: "buy_volume", Type: "double precision"}, {Name: "trade_num", Type: "bigint"}, {Name: "custom", Type: "text"}}
	values := map[string]any{"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 3.0, "quote": 1234.5, "buy_volume": 1.25, "trade_num": int64(9007199254740993), "custom": nil}
	block := &KlineBlock{ExsId: 1, Timeframe: "1d"}
	if err := encodeTransferBlock(block, fields, []*orm.DataSeries{{TimeMS: 1735689600000, EndMS: 1735776000000, Values: values}}, series.ArchiveDialect(false)); err != nil {
		t.Fatal(err)
	}
	db := &seriestest.TransferWriteTx{Schema: fields}
	storage := &ormStorage.Storage{}
	q := ormStorage.NewWithStorage(db, storage).WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{Storage: storage, ClockValid: true, NowMS: 1736294400000})
	if err := importKlines(q, context.Background(), 10001, block); err != nil {
		t.Fatal(err)
	}
	if len(db.Values) != 1 || db.Values[0][0] != int32(10001) {
		t.Fatalf("wrong remap: %+v", db.Values)
	}
	for i, col := range db.Cols {
		if col == "sid" || col == "time" {
			continue
		}
		if !reflect.DeepEqual(db.Values[0][i], values[col]) {
			t.Fatalf("column %s lost: %v != %v", col, db.Values[0][i], values[col])
		}
	}
	if len(db.Execs) < 2 || !strings.HasPrefix(db.Execs[0], "SAVEPOINT ") || !strings.HasPrefix(db.Execs[len(db.Execs)-1], "RELEASE SAVEPOINT ") {
		t.Fatalf("transactional COPY path bypassed: %v", db.Execs)
	}
}

func TestTransferPropagatesShortWrite(t *testing.T) {
	if err := dumpProto(transferLegacyBlock(), ormtest.TransferShortWriter{}); err == nil || !strings.Contains(err.Error(), io.ErrShortWrite.Error()) {
		t.Fatalf("short write swallowed: %v", err)
	}
}

func TestTransferRejectsEmptyOrUnfinishedBeforeMutation(t *testing.T) {
	for _, version := range []uint32{0, transferArchiveVersion} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			dir := t.TempDir()
			f, _ := os.Create(filepath.Join(dir, "exInfo1.dat"))
			if err := dumpProto(&EXInfo{ArchiveVersion: version, Symbols: []*ExSymbolBlock{{Id: 1, Exchange: "binance", Market: "linear", Symbol: "BTC/USDT:USDT"}}}, f); err != nil {
				t.Fatal(err)
			}
			f.Close()
			os.WriteFile(filepath.Join(dir, "kline1.dat"), nil, 0600)
			e := ImportDataWithDeps(dir, 1, KDataTransferDeps{Context: context.Background(), Storage: &ormStorage.Storage{}, Symbols: catalog.NewCatalog(), KlineOptions: &ormStorage.KlineRuntimeOptions{}}, nil)
			if e == nil || strings.Contains(e.Error(), "storage pool") {
				t.Fatalf("invalid archive reached target storage: %v", e)
			}
		})
	}
}

func TestTransferLegacyArchiveAndMalformedArrays(t *testing.T) {
	b := transferLegacyBlock()
	rows, fields, _, err := decodeTransferBlock(b, 1730)
	if err != nil || len(rows) != 1 || len(fields) != 0 || rows[0].Sid != 1730 || rows[0].Values["buy_volume"] != 1.0 {
		t.Fatalf("legacy archive lost: %+v %v", rows, err)
	}
	b.High = nil
	if _, _, _, err := decodeTransferBlock(b, 1730); err == nil {
		t.Fatal("malformed arrays accepted")
	}
}

func TestTransferCompletionManifestDetectsRemovedBlockAndFile(t *testing.T) {
	for _, removeFile := range []bool{false, true} {
		t.Run(fmt.Sprint(removeFile), func(t *testing.T) {
			dir := t.TempDir()
			info := &EXInfo{ArchiveVersion: transferArchiveVersion, Symbols: []*ExSymbolBlock{{Id: 1}}}
			meta, _ := os.Create(filepath.Join(dir, "exInfo1.dat"))
			if err := dumpProto(info, meta); err != nil {
				t.Fatal(err)
			}
			meta.Close()
			path := filepath.Join(dir, "kline1.dat")
			f, _ := os.Create(path)
			dumpProto(transferLegacyBlock(), f)
			boundary, _ := f.Seek(0, io.SeekCurrent)
			dumpProto(transferLegacyBlock(), f)
			f.Close()
			if err := writeTransferManifest(dir, []string{path}); err != nil {
				t.Fatal(err)
			}
			if err := validateTransferArchive(dir, info, []string{path}); err != nil {
				t.Fatal(err)
			}
			files := []string{path}
			if removeFile {
				os.Remove(path)
				files = nil
			} else {
				os.Truncate(path, boundary)
			}
			if err := validateTransferArchive(dir, info, files); err == nil {
				t.Fatal("incomplete archive accepted")
			}
		})
	}
}

func TestTransferSparseRowsUseSeparateWriteBatches(t *testing.T) {
	values := map[string]any{"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 3.0}
	fields := []series.KlineSchemaField{{Name: "open", Type: "double precision"}, {Name: "high", Type: "double precision"}, {Name: "low", Type: "double precision"}, {Name: "close", Type: "double precision"}, {Name: "volume", Type: "double precision"}}
	block := &KlineBlock{ExsId: 1, Timeframe: "1d"}
	if err := encodeTransferBlock(block, fields, []*orm.DataSeries{{TimeMS: 1735689600000, EndMS: 1735776000000, Values: values}, {TimeMS: 1735862400000, EndMS: 1735948800000, Values: values}}, series.ArchiveDialect(false)); err != nil {
		t.Fatal(err)
	}
	db := &seriestest.TransferWriteTx{Schema: fields}
	q := ormStorage.NewWithStorage(db, &ormStorage.Storage{}).WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{ClockValid: true, NowMS: 1736294400000})
	if err := importKlines(q, context.Background(), 99, block); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(db.Batches, []int{1, 1}) {
		t.Fatalf("sparse rows batched across gap: %v", db.Batches)
	}
}

func TestTransferZeroLengthFrameRejected(t *testing.T) {
	f, _ := os.CreateTemp(t.TempDir(), "bad")
	defer f.Close()
	f.Write([]byte{0, 0, 0, 0, 1})
	f.Seek(0, 0)
	if err := readProtoMessage(f, new(KlineBlock)); err == nil {
		t.Fatal("zero frame accepted")
	}
}

func TestTransferContextThroughRetryAndCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tx := &seriestest.TransferContextTx{Duplicate: true}
	root := &seriestest.TransferContextRoot{Tx: tx}
	var accepted int64
	q := ormStorage.NewWithStorage(&ormStorage.SubQueries{Db: root}, &ormStorage.Storage{}).WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{
		ClockValid: true, NowMS: 1736294400000, OnWriteRecords: func(count int64) { accepted += count },
	})
	if err := importKlines(q, ctx, 99, transferLegacyBlock()); err != nil {
		t.Fatal(err)
	}
	if accepted != 1 {
		t.Fatalf("import accepted %d rows, want 1 after retry", accepted)
	}
	if root.BeginCtx != ctx {
		t.Fatal("Begin lost caller context")
	}
	var names []string
	for _, call := range tx.Calls {
		names = append(names, call.Name)
		if call.Ctx != ctx {
			t.Fatalf("%s lost caller context", call.Name)
		}
	}
	if !reflect.DeepEqual(names, []string{"SAVEPOINT banbot_kline_copy", "COPY", "ROLLBACK TO SAVEPOINT banbot_kline_copy", "DELETE FROM bar_crypto_1d WHERE sid = $1 AND time >= $2 AND time < $3", "COPY", "RELEASE SAVEPOINT banbot_kline_copy", "COMMIT"}) {
		t.Fatalf("unexpected transaction operations: %v", names)
	}
}

func TestTransferActiveCopyCancellationAndBoundedCleanup(t *testing.T) {
	for _, outer := range []bool{false, true} {
		t.Run(fmt.Sprint(outer), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			tx := &seriestest.TransferContextTx{Block: make(chan struct{})}
			root := &seriestest.TransferContextRoot{Tx: tx}
			var db ormStorage.DBTX = root
			if outer {
				db = tx
			}
			q := ormStorage.NewWithStorage(&ormStorage.SubQueries{Db: db}, &ormStorage.Storage{}).WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{ClockValid: true, NowMS: 1736294400000})
			done := make(chan error, 1)
			go func() {
				err := importKlines(q, ctx, 99, transferLegacyBlock())
				if err != nil {
					done <- err
				} else {
					done <- nil
				}
			}()
			select {
			case <-tx.Block:
			case <-time.After(time.Second):
				t.Fatal("COPY not reached")
			}
			cancel()
			select {
			case err := <-done:
				if err == nil || !strings.Contains(err.Error(), context.Canceled.Error()) {
					t.Fatalf("cancellation not returned: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("active COPY ignored cancellation")
			}
			rootRollbacks := 0
			cleanupCalls := 0
			for _, call := range tx.Calls {
				if strings.HasPrefix(call.Name, "DELETE") || call.Name == "COMMIT" {
					t.Fatalf("canceled COPY continued mutation: %s", call.Name)
				}
				if call.Ctx != ctx {
					cleanupCalls++
					if call.Err != nil || call.Deadline.IsZero() || time.Until(call.Deadline) > 5*time.Second {
						t.Fatalf("cleanup canceled or unbounded: %+v", call)
					}
				}
				if call.Name == "ROLLBACK" {
					rootRollbacks++
				}
			}
			if cleanupCalls < 2 || (!outer && rootRollbacks != 1) || (outer && rootRollbacks != 0) {
				t.Fatalf("wrong cleanup ownership: cleanup=%d rootRollbacks=%d outer=%v", cleanupCalls, rootRollbacks, outer)
			}
		})
	}
}

func TestTransferCommitCancellationRollsBackOwnedTransaction(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tx := &seriestest.TransferContextTx{CancelCommit: cancel}
	root := &seriestest.TransferContextRoot{Tx: tx}
	var accepted int64
	q := ormStorage.NewWithStorage(root, &ormStorage.Storage{}).WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{
		ClockValid: true, NowMS: 1736294400000, OnWriteRecords: func(count int64) { accepted += count },
	})
	if err := importKlines(q, ctx, 99, transferLegacyBlock()); err == nil || !strings.Contains(err.Error(), context.Canceled.Error()) {
		t.Fatalf("Commit cancellation lost: %v", err)
	}
	last := tx.Calls[len(tx.Calls)-1]
	if last.Name != "ROLLBACK" || last.Err != nil || last.Ctx == ctx || last.Deadline.IsZero() {
		t.Fatalf("Commit failure cleanup unsafe: %+v", last)
	}
	if accepted != 0 {
		t.Fatalf("import counted %d rows from a cancelled commit", accepted)
	}
}
