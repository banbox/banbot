package storage

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/jackc/pgx/v5/pgconn"
)

func ilpStorage(t testing.TB, srv *ormtest.IlpServer, chunk int) *Storage {
	return newTestStorage(t, true, WithStorageOptions(func(o *StorageOptions) {
		o.ILP = ILPOptions{Addr: srv.Listener.Addr().String(), ChunkRows: chunk}
	}))
}

func sliceReq(table string, cols []string, types []ColType, rows [][]any, idempotent bool) *BulkInsert {
	return &BulkInsert{Table: table, Cols: cols, Types: types, TimeCol: 1, Idempotent: idempotent,
		Source: func() RowSource { return &ormtest.SliceSource{Rows: rows} }}
}

func TestILPEncodesTypesNullsAndCustomFields(t *testing.T) {
	srv := ormtest.NewILPServer(t)
	st := ilpStorage(t, srv, 0)
	ts := time.UnixMilli(1_700_000_000_000).UTC()
	cols := []string{"sid", "ts", "open", "volume", "n", "flag", "note", "when"}
	types := []ColType{ColInt32, ColTimestamp, ColFloat64, ColFloat64, ColInt64, 0, 0, 0}
	rows := [][]any{
		// ints are coerced to DOUBLE columns, NULL (nil) columns are omitted, custom fields keep their type
		{int32(7), ts, 1.5, int64(3), int64(9), true, "hello world", ts},
		{int32(7), ts.Add(time.Minute), nil, nil, nil, nil, nil, nil},
	}
	n, err := st.questBulkInsert(context.Background(), st.NewQueries(nil), sliceReq("bar_crypto_1m", cols, types, rows, true))
	if err != nil || n != 2 {
		t.Fatalf("write = %d, %v", n, err)
	}
	lines := srv.Lines()
	if len(lines) != 2 {
		t.Fatalf("lines = %q", lines)
	}
	first := lines[0]
	for _, want := range []string{"bar_crypto_1m ", "sid=7i", "open=1.5", "volume=3", "n=9i", "flag=t", `note="hello world"`, "when=", "1700000000000000000"} {
		if !strings.Contains(first, want) {
			t.Errorf("line %q lacks %q", first, want)
		}
	}
	if strings.Contains(first, "volume=3i") {
		t.Errorf("integer for a DOUBLE column must be written as a float: %s", first)
	}
	second := lines[1]
	if strings.Contains(second, "open=") || strings.Contains(second, "note=") || strings.Contains(second, "n=") || !strings.Contains(second, "sid=7i") {
		t.Errorf("NULL columns must be omitted: %s", second)
	}
}

func TestILPSymbolsComeFirstAndChunksFlushSeparately(t *testing.T) {
	srv := ormtest.NewILPServer(t)
	st := ilpStorage(t, srv, 2)
	ts := time.UnixMilli(1_700_000_000_000).UTC()
	cols := []string{"sid", "ts", "kind", "v"}
	types := []ColType{ColInt32, ColTimestamp, ColSymbol, ColFloat64}
	var rows [][]any
	for i := 0; i < 5; i++ {
		rows = append(rows, []any{int32(1), ts.Add(time.Duration(i) * time.Minute), "a", float64(i)})
	}
	if n, err := st.questBulkInsert(context.Background(), st.NewQueries(nil), sliceReq("t", cols, types, rows, true)); err != nil || n != 5 {
		t.Fatalf("write = %d, %v", n, err)
	}
	if len(srv.Bodies) != 3 {
		t.Fatalf("5 rows in chunks of 2 = %d requests, want 3", len(srv.Bodies))
	}
	if !strings.HasPrefix(srv.Lines()[0], "t,kind=a ") {
		t.Fatalf("symbol must follow the table name: %s", srv.Lines()[0])
	}
}

type recordingDB struct {
	DBTX
	execs []string
	args  [][]any
}

func (r *recordingDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	r.execs = append(r.execs, sql)
	r.args = append(r.args, args)
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func TestILPFailureFallsBackToInsertOnlyWhenIdempotent(t *testing.T) {
	ts := time.UnixMilli(1_700_000_000_000).UTC()
	cols := []string{"sid", "ts", "v"}
	rows := [][]any{{int32(1), ts, 1.0}, {int32(1), ts.Add(time.Minute), 2.0}}

	srv := ormtest.NewILPServer(t)
	srv.Status = http.StatusBadRequest
	st := ilpStorage(t, srv, 0)
	db := &recordingDB{}
	n, err := st.questBulkInsert(context.Background(), st.NewQueries(db), sliceReq("t", cols, nil, rows, true))
	if err != nil || n != 2 || len(db.execs) != 1 {
		t.Fatalf("idempotent fallback: n=%d err=%v execs=%v", n, err, db.execs)
	}
	if st.ilpEnabled() {
		t.Fatal("a failed ILP request must pause ILP")
	}

	// Not idempotent: the error is returned, nothing is rewritten.
	srv2 := ormtest.NewILPServer(t)
	srv2.Status = http.StatusBadRequest
	st2 := ilpStorage(t, srv2, 0)
	db2 := &recordingDB{}
	if _, err := st2.questBulkInsert(context.Background(), st2.NewQueries(db2), sliceReq("t", cols, nil, rows, false)); err == nil || len(db2.execs) != 0 {
		t.Fatalf("non-idempotent write must fail without INSERT: err=%v execs=%v", err, db2.execs)
	}
}

func TestILPUnsupportedValueFallsBackWithoutPausing(t *testing.T) {
	srv := ormtest.NewILPServer(t)
	st := ilpStorage(t, srv, 0)
	ts := time.UnixMilli(1_700_000_000_000).UTC()
	db := &recordingDB{}
	rows := [][]any{{int32(1), ts, map[string]any{"a": 1}}}
	n, err := st.questBulkInsert(context.Background(), st.NewQueries(db), sliceReq("t", []string{"sid", "ts", "blob"}, nil, rows, true))
	if err != nil || n != 1 || len(db.execs) != 1 {
		t.Fatalf("n=%d err=%v execs=%v", n, err, db.execs)
	}
	if !st.ilpEnabled() {
		t.Fatal("a value ILP cannot carry is not a transport failure")
	}
	if len(srv.Bodies) != 0 {
		t.Fatalf("nothing may be sent for an unsupported batch: %v", srv.Bodies)
	}
}

func TestILPDisabledUsesInsert(t *testing.T) {
	for _, addr := range []string{"", "off", "OFF"} {
		st := newTestStorage(t, true, WithStorageOptions(func(o *StorageOptions) { o.ILP = ILPOptions{Addr: addr} }))
		db := &recordingDB{}
		ts := time.UnixMilli(1).UTC()
		if _, err := st.questBulkInsert(context.Background(), st.NewQueries(db), sliceReq("t", []string{"sid", "ts"}, nil, [][]any{{int32(1), ts}}, true)); err != nil || len(db.execs) != 1 {
			t.Fatalf("addr %q: err=%v execs=%v", addr, err, db.execs)
		}
	}
}

func TestILPOptionsFromConfig(t *testing.T) {
	o := ilpOptionsFor(&config.DatabaseConfig{Url: "postgres://admin:quest@qdb.local:8812/qdb"})
	if o.Addr != "qdb.local:9000" || o.User != "admin" || o.Password != "quest" {
		t.Fatalf("defaults = %+v", o)
	}
	o = ilpOptionsFor(&config.DatabaseConfig{Url: "postgres://qdb.local:8812/qdb", IlpAddr: "https://ingest:9443"})
	if o.Addr != "https://ingest:9443" || o.User != "" {
		t.Fatalf("explicit = %+v", o)
	}
	if o := ilpOptionsFor(nil); o.Addr != "" {
		t.Fatalf("nil config = %+v", o)
	}
}

func TestPlaceholderRowsAreCached(t *testing.T) {
	st := newTestStorage(t, true)
	if got := st.placeholderRows(3, 2); got != "($1,$2,$3),($4,$5,$6)" {
		t.Fatalf("placeholders = %s", got)
	}
	if st.placeholderRows(3, 2) != st.placeholderRows(3, 2) {
		t.Fatal("unstable")
	}
	allocs := testing.AllocsPerRun(100, func() { _ = st.placeholderRows(3, 2) })
	if allocs > 1 {
		t.Fatalf("cached placeholders allocate %.0f times", allocs)
	}
}

// BenchmarkILPEncode measures the line protocol path of a 500-row batch, request to a loopback server included.
func BenchmarkILPEncode(b *testing.B) {
	srv := ormtest.NewILPServer(b)
	st := ilpStorage(b, srv, 0)
	rows := ormtest.IlpBenchRows(500)
	req := sliceReq("bar_crypto_1m", ormtest.IlpBenchCols, nil, rows, true)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		srv.Mu.Lock()
		srv.Bodies = srv.Bodies[:0]
		srv.Mu.Unlock()
		if _, err := st.ilpWrite(context.Background(), req); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkInsertBuilderCached is the replacement INSERT fallback: cached placeholder text, one argument slice.
func BenchmarkInsertBuilderCached(b *testing.B) {
	st := newTestStorage(b, true)
	rows := ormtest.IlpBenchRows(500)
	db := &recordingDB{}
	q := st.NewQueries(db)
	req := sliceReq("bar_crypto_1m", ormtest.IlpBenchCols, nil, rows, true)
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		db.execs, db.args = db.execs[:0], db.args[:0]
		if _, err := st.questInsertRows(context.Background(), q, req); err != nil {
			b.Fatal(err)
		}
	}
}
