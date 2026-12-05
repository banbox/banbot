package dev

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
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
			s.RegAPI(app.Group("/api/dev"))
			req := httptest.NewRequest(http.MethodGet, "/api/dev/data_source_capabilities", nil)
			req.Host = tc.host
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			req.Header.Set("X-Forwarded-Host", "localhost:8000")
			if tc.password != "" {
				req.SetBasicAuth("banbot", tc.password)
			}
			resp, err := app.Test(req)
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
	s.RegAPI(app.Group("/api/dev"))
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
			resp, err := app.Test(req)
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
			var got diagnosticSeriesResult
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

func TestDataSeriesDiagnosticsPostgres(t *testing.T) {
	dsn := os.Getenv("BANBOT_TEST_SERIES_DOWNLOAD_PG")
	if dsn == "" {
		t.Skip("set BANBOT_TEST_SERIES_DOWNLOAD_PG to a PostgreSQL connection string")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	control, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close(context.Background())
	schema := fmt.Sprintf("series_diagnostics_test_%d", time.Now().UnixNano())
	identifier := pgx.Identifier{schema}.Sanitize()
	if _, err := control.Exec(ctx, "CREATE SCHEMA "+identifier); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := control.Exec(context.Background(), "DROP SCHEMA "+identifier+" CASCADE"); err != nil {
			t.Error(err)
		}
	}()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	for _, statement := range []string{
		`CREATE TABLE kline_1m (sid INTEGER NOT NULL, time BIGINT NOT NULL, exact_int BIGINT, custom_flag BOOLEAN, label TEXT)`,
		`CREATE TABLE sranges (sid INTEGER, tbl TEXT, timeframe TEXT, start_ms BIGINT, stop_ms BIGINT, has_data BOOLEAN)`,
		`INSERT INTO kline_1m VALUES (7, 1704067200000, 9007199254740993, FALSE, NULL)`,
		`INSERT INTO sranges VALUES (7, 'kline_1m', '1m', 1704067200000, 1704067260000, TRUE), (7, 'kline_1m', '1m', 1704067260000, 1704067320000, FALSE)`,
	} {
		if _, err := pool.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	s, _ := newSeriesDownloadTestServer(t)
	s.Data.Storage = orm.NewStorage(pool, false, schema)
	app := newWebApp()
	s.RegAPI(app.Group("/api/dev"))
	req := httptest.NewRequest(http.MethodGet, "/api/dev/data_series_diagnostics?source=kline&timeframe=1m&sid=7&start=1704067200000&end=1704067380000", nil)
	req.Host = "localhost"
	resp, err := app.Test(req)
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
	for _, part := range []string{
		`"name":"exact_int","type":"bigint","nullability":"nullable"`,
		`"name":"time","type":"bigint","nullability":"not-null"`,
		`"exact_int":9007199254740993`, `"label":null`, `"custom_flag":false`,
		`"start_ms":1704067200000,"end_ms":1704067260000,"state":"covered"`,
		`"start_ms":1704067260000,"end_ms":1704067320000,"state":"known_empty"`,
		`"start_ms":1704067320000,"end_ms":1704067380000,"state":"unverified"`,
	} {
		if !strings.Contains(string(body), part) {
			t.Errorf("missing %s in %s", part, body)
		}
	}
}
