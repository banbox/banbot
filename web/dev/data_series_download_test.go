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

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const testSeriesDownloadPath = "/api/dev/data_series_download"
const testSeriesDownloadBody = `{"source":"kline","timeframe":"1m","sid":7,"start_ms":1704067200000,"end_ms":1704067320000,"idempotency_key":"series-1"}`

func newSeriesDownloadTestServer(t *testing.T) (*DevServer, *fiber.App) {
	t.Helper()
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop(); s.Join() })
	s.Data.Clock = btime.NewClockState(false, time.UTC)
	s.Data.Core = &core.State{}
	s.Data.Storage = orm.NewStorage(nil, false, "download-test")
	s.Data.Catalog = data.NewDataSourceCatalog()
	s.Data.Symbols = orm.NewSymbolState()
	if err := s.Data.Symbols.SetExSymbols([]*orm.ExSymbol{
		{ID: 7, Exchange: "fixture", Market: banexg.MarketSpot, Symbol: "BTC/USDT"},
		{ID: 8, Exchange: "fixture", Market: banexg.MarketLinear, Symbol: "BTC/USDT:USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	s.Data.Exchange = &banexg.Exchange{
		ExgInfo: &banexg.ExgInfo{ID: "fixture", MarketType: banexg.MarketSpot, Markets: banexg.MarketMap{
			"BTC/USDT": {Symbol: "BTC/USDT", Type: banexg.MarketSpot, Spot: true},
		}},
		Has: map[string]map[string]int{banexg.MarketSpot: {banexg.ApiFetchOHLCV: banexg.HasOk}},
	}
	app := fiber.New()
	app.Post(testSeriesDownloadPath, s.handleDataSeriesDownload)
	app.Get("/api/dev/download_task", s.getDownloadTask)
	return s, app
}

func callSeriesDownload(t *testing.T, app *fiber.App, method, path, body string, wantStatus int) int64 {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	res, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != wantStatus {
		t.Fatalf("status = %d, want %d: %s", res.StatusCode, wantStatus, raw)
	}
	if wantStatus != http.StatusOK {
		return 0
	}
	var result struct {
		Data struct {
			ID     int64
			Status int64
		}
	}
	if err := json.Unmarshal(raw, &result); err != nil || result.Data.ID <= 0 {
		t.Fatalf("invalid task response %s: %v", raw, err)
	}
	if method == http.MethodGet && result.Data.Status != int64(ormu.BtStatusDone) {
		t.Fatalf("download did not complete: %s", raw)
	}
	return result.Data.ID
}

func TestSeriesDownloadRejectsUntrustedInput(t *testing.T) {
	s, app := newSeriesDownloadTestServer(t)
	for _, tc := range []struct {
		name, body string
		status     int
	}{
		{"source injection", strings.Replace(testSeriesDownloadBody, "kline", "kline; DROP TABLE task", 1), 400},
		{"timeframe injection", strings.Replace(testSeriesDownloadBody, "1m", "1m;$(touch pwn)", 1), 400},
		{"timeframe overflow", strings.Replace(testSeriesDownloadBody, "1m", "9999999999999999999y", 1), 400},
		{"SID injection", strings.Replace(testSeriesDownloadBody, ":7", `:"7 OR 1=1"`, 1), 400},
		{"foreign market", strings.Replace(testSeriesDownloadBody, ":7", ":8", 1), 404},
		{"file arguments", strings.TrimSuffix(testSeriesDownloadBody, "}") + `,"folder":"../../tmp"}`, 400},
		{"trailing object", testSeriesDownloadBody + `{}`, 400},
		{"oversized JSON", testSeriesDownloadBody + strings.Repeat(" ", 4096), 413},
		{"physical bar limit", `{"source":"kline","timeframe":"5m","sid":7,"start_ms":1704067200000,"end_ms":1710067260000,"idempotency_key":"series-1"}`, 400},
		{"time overflow", strings.Replace(testSeriesDownloadBody, ":1704067320000", ":9223372036854775807", 1), 400},
		{"invalid K-line timestamp", strings.Replace(testSeriesDownloadBody, ":1704067200000", ":60000", 1), 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			callSeriesDownload(t, app, http.MethodPost, testSeriesDownloadPath, tc.body, tc.status)
		})
	}
	s.Data.Core.NetDisable = true
	if seriesDownloadAvailable(s.Data, orm.SeriesSourceKline) {
		t.Fatal("network-disabled runtime advertises K-line downloads")
	}
	callSeriesDownload(t, app, http.MethodPost, testSeriesDownloadPath, testSeriesDownloadBody, 400)
	if _, err := os.Stat(s.PubDBPath()); !os.IsNotExist(err) {
		t.Fatalf("rejected requests opened the task database: %v", err)
	}
}

func TestSeriesDownloadQueuesKlineTask(t *testing.T) {
	s, app := newSeriesDownloadTestServer(t)
	calls := make(chan DataToolsArgs, 2)
	s.maintenance = func(_ context.Context, _ *data.RuntimeDeps, args *DataToolsArgs, _ *utils.StagedPrg) *errs.Error {
		calls <- *args
		return nil
	}
	// Idempotency keys are opaque and are passed to SQLite as bound values.
	body := strings.Replace(testSeriesDownloadBody, "series-1", "series'); --", 1)
	id := callSeriesDownload(t, app, http.MethodPost, testSeriesDownloadPath, body, 200)
	retryID := callSeriesDownload(t, app, http.MethodPost, testSeriesDownloadPath, body, 200)
	if retryID != id {
		t.Fatalf("retry queued task %d, want %d", retryID, id)
	}
	changed := strings.Replace(body, ":1704067320000", ":1704067380000", 1)
	callSeriesDownload(t, app, http.MethodPost, testSeriesDownloadPath, changed, 409)
	s.Join()
	if len(calls) != 1 {
		t.Fatalf("worker ran %d times", len(calls))
	}
	args := <-calls
	if args.Action != "download" || args.Exchange != "fixture" || args.Market != banexg.MarketSpot ||
		strings.Join(args.Pairs, ",") != "BTC/USDT" || strings.Join(args.Periods, ",") != "1m" ||
		args.StartMs != 1704067200000 || args.EndMs != 1704067320000 {
		t.Fatalf("unexpected maintenance arguments: %+v", args)
	}
	callSeriesDownload(t, app, http.MethodGet, fmt.Sprintf("/api/dev/download_task?id=%d", id), "", 200)
}

func TestSeriesDownloadCatalogCapability(t *testing.T) {
	s, _ := newSeriesDownloadTestServer(t)
	for _, src := range []data.DataSource{
		data.NewOpenInterestDataSource(s.Data), data.NewFundingRateDataSource(s.Data), data.NewPremiumKlineDataSource(s.Data),
	} {
		if err := s.Data.Catalog.RegisterDataSource(src); err != nil {
			t.Fatal(err)
		}
	}
	adapter := s.Data.Exchange.(*banexg.Exchange)
	adapter.MarketType = banexg.MarketLinear
	s.Data.Exchange = &exg.BotExchange{BanExchange: adapter}
	for _, name := range []string{orm.SeriesSourceOpenInterest, orm.SeriesSourceFundingRate, orm.SeriesSourcePremiumKline, orm.SeriesSourceDerived} {
		if seriesDownloadAvailable(s.Data, name) {
			t.Fatalf("advertised an unsupported download for %s", name)
		}
	}
}

func TestSeriesDownloadQueuesCatalogTask(t *testing.T) {
	dsn := os.Getenv("BANBOT_TEST_SERIES_DOWNLOAD_PG")
	if dsn == "" {
		t.Skip("set BANBOT_TEST_SERIES_DOWNLOAD_PG to a PostgreSQL connection string")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	schema := fmt.Sprintf("series_download_test_%d", time.Now().UnixNano())
	schemaSQL := pgx.Identifier{schema}.Sanitize()
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+schemaSQL); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := conn.Exec(context.Background(), "DROP SCHEMA "+schemaSQL+" CASCADE"); err != nil {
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
	_, err = pool.Exec(ctx, `CREATE TABLE sranges (
		sid int NOT NULL, tbl text NOT NULL, timeframe text NOT NULL,
		start_ms bigint NOT NULL, stop_ms bigint NOT NULL, has_data boolean NOT NULL,
		PRIMARY KEY (sid, tbl, timeframe, start_ms)
	)`)
	if err != nil {
		t.Fatal(err)
	}
	s, app := newSeriesDownloadTestServer(t)
	defer func() { s.Stop(); s.Join() }()
	s.Data.Storage = orm.NewStorage(pool, false, schema)
	const source = "test_download"
	info := orm.NewSeriesInfo(source, "1m", []orm.SeriesField{{Name: "label", Type: "string"}})
	if err := s.Data.Catalog.RegisterFuncDataSource(info, func(_ context.Context, sub *orm.Subscription, startMS, endMS int64) ([]*orm.DataRecord, error) {
		if sub.ExSymbol.ID != 7 || startMS != 1704067200000 || endMS != 1704067320000 {
			return nil, fmt.Errorf("unexpected subscription range")
		}
		return []*orm.DataRecord{{TimeMS: startMS, EndMS: startMS + 60000, Values: map[string]any{"label": "downloaded"}}}, nil
	}, nil); err != nil {
		t.Fatal(err)
	}
	if !seriesDownloadAvailable(s.Data, source) {
		t.Fatal("registered fixed-interval history is unavailable")
	}
	body := strings.Replace(testSeriesDownloadBody, "kline", source, 1)
	if code := s.claimMaintenance(); code != http.StatusOK {
		t.Fatalf("claim maintenance: %d", code)
	}
	callSeriesDownload(t, app, http.MethodPost, testSeriesDownloadPath, body, 409)
	s.dataTools.EndTask()
	s.wg.Done()
	id := callSeriesDownload(t, app, http.MethodPost, testSeriesDownloadPath, body, 200)
	s.Join()
	if got := callSeriesDownload(t, app, http.MethodPost, testSeriesDownloadPath, body, 200); got != id {
		t.Fatalf("retry task = %d, want %d", got, id)
	}
	callSeriesDownload(t, app, http.MethodPost, testSeriesDownloadPath, testSeriesDownloadBody, 409)
	callSeriesDownload(t, app, http.MethodGet, fmt.Sprintf("/api/dev/download_task?id=%d", id), "", 200)
	rows, readErr := orm.NewSeriesRepo(s.Data.Storage).QuerySeriesRange(ctx, info, 7, 1704067200000, 1704067320000, 10)
	if readErr != nil || len(rows) != 1 || rows[0].Values["label"] != "downloaded" {
		t.Fatalf("stored rows = %+v, error = %v", rows, readErr)
	}
}
