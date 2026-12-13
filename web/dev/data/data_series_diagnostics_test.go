package data

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm/schemas"

	"github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	wdata "github.com/banbox/banbot/web/workspace/data"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
)

func TestDataDiagnosticRoutesHonorWebAuthAndOrigin(t *testing.T) {
	s, _ := newSeriesDownloadTestServer(t)
	for _, tc := range []struct {
		name, host, origin, password string
		requirePassword              bool
		status                       int
	}{
		{name: "localhost", host: "localhost:8000", status: 200},
		{name: "rebound host", host: "dev.example:8000", status: 401},
		{name: "cross origin", host: "localhost:8000", origin: "https://other.example", status: 403},
		{name: "same origin", host: "localhost:8000", origin: "http://localhost:8000", status: 200},
		{name: "remote anonymous", host: "dev.example:8000", requirePassword: true, status: 401},
		{name: "remote Basic Auth", host: "dev.example:8000", origin: "http://dev.example:8000", requirePassword: true, password: "test-password", status: 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := newWebApp()
			if tc.requirePassword {
				app.Use(webBasicAuth("test-password"))
			}
			regAPI(s, app.Group("/api/dev"))
			req := httptest.NewRequest(http.MethodGet, "/api/dev/data_source_capabilities", nil)
			req.Host = tc.host
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			req.Header.Set("X-Forwarded-Host", "localhost:8000")
			if tc.password != "" {
				req.SetBasicAuth("banbot", tc.password)
			}
			resp, err := app.Test(req, -1)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.status {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.status)
			}
			if tc.status == 200 && resp.Header.Get("Cache-Control") != "no-store" {
				t.Fatal("diagnostic response is cacheable")
			}
		})
	}
}

func TestDataSeriesDiagnosticsSchemaOnly(t *testing.T) {
	s, _ := newSeriesDownloadTestServer(t)
	info := orm.NewSeriesInfo("fixture", "1h", []orm.SeriesField{
		{Name: "custom_qty", Type: "int"}, {Name: "custom_context", Type: "json"}, {Name: "custom_flag", Type: "bool"},
	})
	err := s.Data.Catalog.RegisterFuncDataSource(info, func(context.Context, *orm.Subscription, int64, int64) ([]*orm.DataRecord, error) {
		t.Error("schema lookup fetched history")
		return nil, nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	app := newWebApp()
	regAPI(s, app.Group("/api/dev"))
	for _, tc := range []struct {
		query  string
		status int
	}{
		{"source=fixture&timeframe=1h", 200},
		{"source=../fixture", 400},
		{"source=fixture&timeframe=1h%3B--", 400},
		{"source=fixture&timeframe=1h&sid=999&start=1&end=2", 404},
		{"source=fixture&timeframe=1h&sid=7&start=60&end=50", 400},
		{"source=kline&timeframe=1m&sid=7&start=60000&end=180000", 400},
	} {
		t.Run(tc.query, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/dev/data_series_diagnostics?"+tc.query, nil)
			req.Host = "localhost"
			resp, err := app.Test(req, -1)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.status {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.status)
			}
			if resp.StatusCode != 200 {
				return
			}
			var got wdata.SeriesResult
			if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
				t.Fatal(err)
			}
			if got.Schema == nil || got.Schema.Table != info.Binding.Table || len(got.Schema.Fields) != len(info.Binding.Fields) {
				t.Fatalf("invalid schema: %+v", got.Schema)
			}
			for i, field := range got.Schema.Fields {
				if field.Name != info.Binding.Fields[i].Name || field.Type != info.Binding.Fields[i].Type || field.Nullability != "nullable" {
					t.Fatalf("invalid field: %+v", field)
				}
			}
		})
	}
}

// seriesTestPg opens the PostgreSQL named by BANBOT_TEST_SERIES_DOWNLOAD_PG through the production path
// (ormStorage.OpenStorage + Storage.EnsureSchema), so the tests run on the real banbot schema: bar tables of every
// family, sranges. The database is shared: tests write under sids unique to the run (the returned base and the
// ids after it), delete their own rows and never drop or truncate a production table.
func seriesTestPg(t *testing.T) (*ormStorage.Storage, int32) {
	t.Helper()
	dsn := os.Getenv("BANBOT_TEST_SERIES_DOWNLOAD_PG")
	if dsn == "" {
		t.Skip("set BANBOT_TEST_SERIES_DOWNLOAD_PG to a TimescaleDB connection string")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cfg := &config.DatabaseConfig{Url: dsn, DbType: "timescale", AutoCreate: true, Migrate: true, MaxPoolSize: 10}
	storage, err := ormStorage.OpenStorage(ctx, cfg, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(storage.Close)
	if storage.IsQuestDB() {
		t.Fatal("BANBOT_TEST_SERIES_DOWNLOAD_PG names a QuestDB server")
	}
	if err := storage.EnsureSchema(ctx, cfg, schemas.RefSteps()); err != nil {
		t.Fatal(err)
	}
	return storage, int32(1_100_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(90_000_000))
}

func TestDataSeriesDiagnosticsPostgres(t *testing.T) {
	storage, base := seriesTestPg(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := storage.Pool()
	run := fmt.Sprintf("D%d", base)
	crypto := &orm.Instrument{ID: base, Scope: "fixture", Kind: orm.KindSpot, Symbol: run + "/USDT", Base: run, Quote: "USDT"}
	stock := &orm.Instrument{ID: base + 1, Scope: "fixture", Asset: banexg.AssetStock, Kind: orm.KindSpot, Symbol: run + ".SH", Base: run, Quote: "CNY"}
	if crypto.BarTable("1m") != "bar_crypto_1m" || stock.BarTable("1m") != "bar_stock_1m" {
		t.Fatalf("fixture tables: %s, %s", crypto.BarTable("1m"), stock.BarTable("1m"))
	}
	s, _ := newSeriesDownloadTestServer(t)
	s.Data.Storage = storage
	for _, ins := range []*orm.Instrument{crypto, stock} {
		if err := s.Data.Symbols.CacheChecked(ins); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		for _, ins := range []*orm.Instrument{crypto, stock} {
			for _, statement := range []string{
				"DELETE FROM " + pgx.Identifier{ins.BarTable("1m")}.Sanitize() + " WHERE sid = $1",
				"DELETE FROM sranges WHERE sid = $1",
			} {
				if _, err := pool.Exec(context.Background(), statement, ins.ID); err != nil {
					t.Error(err)
				}
			}
		}
	})
	// Extension columns are added to the bar table of the instrument's family only (production path), and
	// written onto an existing bar row.
	const startMS = int64(1704067200000)
	ext := series.NewKLineSeriesStoreWithStorage(series.NewKLineSeriesInfo(orm.SeriesSourceKline, "1m", []orm.SeriesField{
		{Name: "diag_exact_int", Type: "int"}, {Name: "diag_flag", Type: "bool"}, {Name: "diag_label", Type: "string"},
	}), storage)
	if err := ext.EnsureFor(ctx, crypto); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO "+pgx.Identifier{crypto.BarTable("1m")}.Sanitize()+
		" (sid, time, open, high, low, close, volume) VALUES ($1, $2, 1, 2, 0.5, 1.5, 10)", crypto.ID, startMS); err != nil {
		t.Fatal(err)
	}
	if err := ext.Write(ctx, crypto, []*orm.DataRecord{{TimeMS: startMS, Values: map[string]any{
		"diag_exact_int": int64(9007199254740993), "diag_flag": false, "diag_label": nil,
	}}}); err != nil {
		t.Fatal(err)
	}
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	for _, span := range []struct {
		start   int64
		hasData bool
	}{{startMS, true}, {startMS + 60000, false}} {
		if err := series.On(q).UpdateSRanges(ctx, crypto.ID, crypto.BarTable("1m"), "1m", span.start, span.start+60000, span.hasData); err != nil {
			conn.Release()
			t.Fatal(err)
		}
	}
	conn.Release()

	app := newWebApp()
	regAPI(s, app.Group("/api/dev"))
	get := func(sid int32) string {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, fmt.Sprintf(
			"/api/dev/data_series_diagnostics?source=kline&timeframe=1m&sid=%d&start=1704067200000&end=1704067380000", sid), nil)
		req.Host = "localhost"
		resp, err := app.Test(req, 120000)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != 200 {
			t.Fatalf("status = %d, body = %s", resp.StatusCode, body)
		}
		return string(body)
	}
	body := get(crypto.ID)
	for _, part := range []string{
		`"table":"bar_crypto_1m"`,
		`"name":"diag_exact_int","type":"bigint","nullability":"nullable"`,
		`"name":"time","type":"bigint","nullability":"not-null"`,
		`"name":"quote"`, `"name":"trade_num"`,
		`"diag_exact_int":9007199254740993`, `"diag_label":null`, `"diag_flag":false`,
		`"start_ms":1704067200000,"end_ms":1704067260000,"state":"covered"`,
		`"start_ms":1704067260000,"end_ms":1704067320000,"state":"known_empty"`,
		`"start_ms":1704067320000,"end_ms":1704067380000,"state":"unverified"`,
	} {
		if !strings.Contains(body, part) {
			t.Errorf("missing %s in %s", part, body)
		}
	}
	for _, part := range []string{`"name":"limit_up"`, `"name":"amount"`} {
		if strings.Contains(body, part) {
			t.Errorf("default-family schema carries %s: %s", part, body)
		}
	}
	// A stock is described by the table of its own family: its columns, none of the default family's and none
	// of the extension columns added to bar_crypto_1m.
	body = get(stock.ID)
	for _, part := range []string{
		`"table":"bar_stock_1m"`,
		`"name":"amount","type":"double precision","nullability":"nullable"`,
		`"name":"pre_close","type":"double precision","nullability":"nullable"`,
		`"name":"limit_up","type":"double precision","nullability":"nullable"`,
		`"name":"limit_down","type":"double precision","nullability":"nullable"`,
		`"name":"close","type":"double precision","nullability":"not-null"`,
	} {
		if !strings.Contains(body, part) {
			t.Errorf("missing %s in %s", part, body)
		}
	}
	for _, part := range []string{`"name":"quote"`, `"name":"buy_volume"`, `"name":"trade_num"`, `"name":"diag_exact_int"`} {
		if strings.Contains(body, part) {
			t.Errorf("stock schema carries %s: %s", part, body)
		}
	}

	// The MCP schema tool describes the family table of the instrument it is asked about.
	schemaOf := func(sid int32, fields ...string) (series.KlineProjectionSchema, error) {
		got, err := wdata.SeriesSchema(ctx, s.Data, wdata.Selector{Source: orm.SeriesSourceKline, TimeFrame: "1m", Fields: fields}, sid)
		if err != nil {
			return series.KlineProjectionSchema{}, err
		}
		return got.(series.KlineProjectionSchema), nil
	}
	names := func(schema series.KlineProjectionSchema) string {
		out := make([]string, len(schema.Fields))
		for i, field := range schema.Fields {
			out[i] = field.Name
		}
		return strings.Join(out, ",")
	}
	if got, err := schemaOf(0); err != nil || got.Table != "bar_crypto_1m" ||
		names(got) != "buy_volume,close,high,low,open,quote,sid,time,trade_num,volume" {
		t.Fatalf("default schema = %s %q, %v", got.Table, names(got), err)
	}
	if got, err := schemaOf(crypto.ID, "diag_exact_int"); err != nil || got.Table != "bar_crypto_1m" || names(got) != "diag_exact_int,sid,time" {
		t.Fatalf("crypto extension schema = %s %q, %v", got.Table, names(got), err)
	}
	if got, err := schemaOf(stock.ID); err != nil || got.Table != "bar_stock_1m" ||
		names(got) != "amount,close,high,limit_down,limit_up,low,open,pre_close,sid,time,volume" {
		t.Fatalf("stock schema = %s %q, %v", got.Table, names(got), err)
	}
	if _, err := schemaOf(stock.ID, "diag_exact_int"); err == nil {
		t.Fatal("an extension column of bar_crypto_1m was admitted for a stock")
	}
	if _, err := schemaOf(base + 2); err == nil {
		t.Fatal("an unregistered sid was described")
	}
}
