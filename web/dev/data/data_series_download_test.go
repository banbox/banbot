package data

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/httpguard"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	datasource "github.com/banbox/banbot/data/source"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/series/seriestest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/web/op"
	wdata "github.com/banbox/banbot/web/workspace/data"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
	"github.com/jackc/pgx/v5"
)

const testSeriesDownloadPath = "/api/dev/data_series_download"
const testSeriesDownloadBody = `{"source":"kline","timeframe":"1m","sid":7,"start_ms":1704067200000,"end_ms":1704067320000,"idempotency_key":"series-1"}`

func newSeriesDownloadTestServer(t *testing.T) (*Handlers, *fiber.App) {
	t.Helper()
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop(); s.Join() })
	s.Data.Clock = btime.NewClockState(false, time.UTC)
	s.Data.Core = &core.State{}
	s.Data.Storage = ormStorage.NewStorage(nil, false, "download-test")
	s.Data.Catalog = datasource.NewDataSourceCatalog()
	s.Data.Symbols = catalog.NewCatalog()
	if err := s.Data.Symbols.SetInstruments([]*orm.Instrument{
		{ID: 7, Scope: "fixture", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		{ID: 8, Scope: "fixture", Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	bindTestMarkets(s, exgvenue.AsBanExchange(&banexg.Exchange{
		ExgInfo: &banexg.ExgInfo{ID: "fixture", MarketType: banexg.MarketSpot},
		MarketStore: banexg.MarketStore{Markets: banexg.MarketMap{
			"BTC/USDT": {Symbol: "BTC/USDT", Type: banexg.MarketSpot, Spot: true},
		}},
		Has: map[string]map[string]int{banexg.MarketSpot: {banexg.ApiFetchOHLCV: banexg.HasOk}},
	}))
	app := fiber.New()
	op.Fiber(app.Group("/api/dev"), op.FiberOptions{Principal: base.OwnerPrincipal, Before: []fiber.Handler{httpguard.LimitBody(SeriesDownloadBodyLimit)}}, s.seriesDownloadOp())
	devapi.MountOps(app.Group("/api/dev"), []op.Op{s.DownloadTaskOp()})
	return s, app
}

func callSeriesDownload(t *testing.T, app *fiber.App, method, path, body string, wantStatus int) int64 {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	res, err := app.Test(req, -1) // fiber defaults to a 1s deadline, which a loaded machine exceeds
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
		ID     int64
		Status int64
		Data   struct {
			ID     int64
			Status int64
		}
	}
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatalf("invalid task response %s: %v", raw, err)
	}
	if result.ID > 0 { // operations answer with the bare task
		result.Data.ID, result.Data.Status = result.ID, result.Status
	}
	if result.Data.ID <= 0 {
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
	s.Data.Core.SetNetDisable(true)
	if wdata.DownloadAvailable(s.Data, orm.SeriesSourceKline) {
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
	s.maintenance = func(_ context.Context, _ *data.RuntimeDeps, args *DataToolsArgs, _ *cliui.StagedPrg) *errs.Error {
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
	if args.Action != "download" || exgvenue.VenueID(args.Exg) != "fixture" || args.Market != "fixture_spot" ||
		strings.Join(args.Pairs, ",") != "BTC/USDT" || strings.Join(args.Periods, ",") != "1m" ||
		args.StartMs != 1704067200000 || args.EndMs != 1704067320000 {
		t.Fatalf("unexpected maintenance arguments: %+v", args)
	}
	callSeriesDownload(t, app, http.MethodGet, fmt.Sprintf("/api/dev/download_task?id=%d", id), "", 200)
}

func TestSeriesDownloadCatalogCapability(t *testing.T) {
	s, _ := newSeriesDownloadTestServer(t)
	for _, src := range []datasource.DataSource{
		datasource.NewOpenInterestDataSource(s.Data), datasource.NewFundingRateDataSource(s.Data), datasource.NewPremiumKlineDataSource(s.Data),
	} {
		if err := s.Data.Catalog.RegisterDataSource(src); err != nil {
			t.Fatal(err)
		}
	}
	adapter := s.Markets().First().DataExchange()
	adapter.GetExg().MarketType = banexg.MarketLinear
	scoped := *s.Data
	scoped.Exchange = &exgvenue.BotExchange{BanExchange: adapter}
	for _, name := range []string{orm.SeriesSourceOpenInterest, orm.SeriesSourceFundingRate, orm.SeriesSourcePremiumKline, orm.SeriesSourceDerived} {
		if wdata.DownloadAvailable(&scoped, name) {
			t.Fatalf("advertised an unsupported download for %s", name)
		}
	}
}

func TestSeriesDownloadQueuesCatalogTask(t *testing.T) {
	storage, sid := seriesTestPg(t)
	runSeriesDownloadQueuesCatalogTask(t, storage, sid)
}

// TestSeriesDownloadQueuesCatalogTaskInMemory runs the same task flow with the series stored in an in-memory repo.
func TestSeriesDownloadQueuesCatalogTaskInMemory(t *testing.T) {
	runSeriesDownloadQueuesCatalogTask(t, nil, 4242)
}

// runSeriesDownloadQueuesCatalogTask drives a catalog series download through the HTTP task API; a nil storage
// keeps the series in memory.
func runSeriesDownloadQueuesCatalogTask(t *testing.T, storage *ormStorage.Storage, sid int32) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, app := newSeriesDownloadTestServer(t)
	defer func() { s.Stop(); s.Join() }()
	var repo series.SeriesRepo
	if storage != nil {
		s.Data.Storage = storage
		repo = series.NewSeriesRepo(storage)
	} else {
		mem := seriestest.NewMemRepo()
		s.series, repo = mem, mem
	}
	symbol := &orm.Instrument{ID: sid, Scope: "fixture", Kind: orm.KindSpot, Symbol: fmt.Sprintf("S%d/USDT", sid), Base: fmt.Sprintf("S%d", sid), Quote: "USDT"}
	if err := s.Data.Symbols.CacheChecked(symbol); err != nil {
		t.Fatal(err)
	}
	// The source and its table belong to this run; coverage goes to the production sranges table.
	source := fmt.Sprintf("test_download_%d", sid)
	info := orm.NewSeriesInfo(source, "1m", []orm.SeriesField{{Name: "label", Type: "string"}})
	if storage != nil {
		t.Cleanup(func() {
			pool := storage.Pool()
			if _, err := pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+pgx.Identifier{info.Binding.Table}.Sanitize()); err != nil {
				t.Error(err)
			}
			if _, err := pool.Exec(context.Background(), "DELETE FROM sranges WHERE sid = $1", sid); err != nil {
				t.Error(err)
			}
		})
	}
	if err := s.Data.Catalog.RegisterFuncDataSource(info, func(_ context.Context, sub *orm.Subscription, startMS, endMS int64) ([]*orm.DataRecord, error) {
		if sub.Ins.ID != sid || startMS != 1704067200000 || endMS != 1704067320000 {
			return nil, fmt.Errorf("unexpected subscription range")
		}
		return []*orm.DataRecord{{TimeMS: startMS, EndMS: startMS + 60000, Values: map[string]any{"label": "downloaded"}}}, nil
	}, nil); err != nil {
		t.Fatal(err)
	}
	// a download runs on the data venue of the instrument's market
	market := s.Data.Symbols.MarketOf(s.Data.Symbols.BySID(sid))
	if market == nil || !wdata.DownloadAvailable(s.Data.ForMarket(market), source) {
		t.Fatal("registered fixed-interval history is unavailable")
	}
	sidBody := strings.Replace(testSeriesDownloadBody, `"sid":7`, fmt.Sprintf(`"sid":%d`, sid), 1)
	body := strings.Replace(sidBody, "kline", source, 1)
	if code := s.ClaimMaintenance(); code != http.StatusOK {
		t.Fatalf("claim maintenance: %d", code)
	}
	callSeriesDownload(t, app, http.MethodPost, testSeriesDownloadPath, body, 409)
	s.Tools.EndTask()
	s.Wg.Done()
	id := callSeriesDownload(t, app, http.MethodPost, testSeriesDownloadPath, body, 200)
	s.Join()
	if got := callSeriesDownload(t, app, http.MethodPost, testSeriesDownloadPath, body, 200); got != id {
		t.Fatalf("retry task = %d, want %d", got, id)
	}
	callSeriesDownload(t, app, http.MethodPost, testSeriesDownloadPath, sidBody, 409)
	callSeriesDownload(t, app, http.MethodGet, fmt.Sprintf("/api/dev/download_task?id=%d", id), "", 200)
	rows, readErr := repo.QuerySeriesRange(ctx, info, sid, 1704067200000, 1704067320000, 10)
	if readErr != nil || len(rows) != 1 || rows[0].Values["label"] != "downloaded" {
		t.Fatalf("stored rows = %+v, error = %v", rows, readErr)
	}
}
