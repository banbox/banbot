package live

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/banbox/banbot/orm/schemas"

	ormSeries "github.com/banbox/banbot/orm/series"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/spider"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/textx"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// TestWatchOhlcv is a manual check, not a CI test: it connects to a running spider service and the live exchange
// of the developer's own config.yml and watches forever (RunForever). Set BANBOT_TEST_SPIDER_ADDR (the spider
// address, e.g. 127.0.0.1:6789) with BanDataDir pointing at a loadable config to run it.
func TestWatchOhlcv(t *testing.T) {
	testutil.RequireIntegration(t)
	spiderAddr := os.Getenv("BANBOT_TEST_SPIDER_ADDR")
	if spiderAddr == "" {
		t.Skip("manual test: set BANBOT_TEST_SPIDER_ADDR to a running spider service to watch live ohlcv")
	}
	snapshot, markets, storage, err := initApp()
	if err != nil {
		panic(err)
	}
	defer markets.Close()
	defer storage.Close()
	// the runtime watches its only market; the watcher accepts spider messages of that market's identity
	only, err := markets.Sole("TestWatchOhlcv")
	if err != nil {
		panic(err)
	}
	exchange := only.DataExchange()
	market := exchange.Info().MarketType
	state, err_ := core.NewState(context.Background())
	if err_ != nil {
		panic(err_)
	}
	state.SetMode(core.ModeLive)
	symbols := ormCatalog.NewCatalogWithStorage(storage, nil, only.DataVenueID())
	symbols.BindMarkets(markets)
	deps := &data.RuntimeDeps{
		Env: &rtenv.Env{Core: state, Clock: btime.NewClockState(false, nil), Config: snapshot, Symbols: symbols, Markets: markets},

		Market: marketstate.NewMarketState(),
	}
	client, err := NewSeriesWatcher(deps, spiderAddr)
	if err != nil {
		panic(err)
	}
	client.OnDataMsg = func(msg *spider.SeriesMsg) {
		if len(msg.Rows) == 0 {
			return
		}
		code := fmt.Sprintf("%s.%d", msg.Market, msg.Sid)
		k, err := msg.Rows[0].OHLCV()
		if err != nil {
			return
		}
		dateStr := btime.ToDateStr(k.Time, core.DefaultDateFmt)
		barStr := fmt.Sprintf("%f %f %f %f %f", k.Open, k.High, k.Low, k.Close, k.Volume)
		log.Info("receive", zap.String("code", code), zap.Int("num", len(msg.Rows)),
			zap.Int("tfSecs", msg.TFSecs), zap.Int("intv", msg.Interval),
			zap.String("date", dateStr), zap.String("bar", barStr))
	}
	quote := "USDT"
	codes := []string{"BTC", "ETH", "SOL"}
	jobs := make([]WatchJob, 0, len(codes))
	for _, code := range codes {
		var symbol string
		if market == banexg.MarketSpot {
			symbol = fmt.Sprintf("%s/%s", code, quote)
		} else if market == banexg.MarketLinear {
			symbol = fmt.Sprintf("%s/%s:%s", code, quote, quote)
		} else if market == banexg.MarketInverse {
			symbol = fmt.Sprintf("%s/%s:%s", quote, code, quote)
		} else {
			panic("unsupported market")
		}
		jobs = append(jobs, WatchJob{
			Symbol:    symbol,
			TimeFrame: "1m",
		})
	}
	err = client.WatchJobs(only.DataVenueID(), market, "ohlcv", jobs...)
	if err != nil {
		panic(err)
	}
	err = client.RunForever()
	if err != nil {
		panic(err)
	}
}

// initApp loads the configuration of an integration test, creates its markets and opens its storage.
func initApp() (*config.Spec, *exgmarket.Markets, *ormStorage.Storage, *errs.Error) {
	var args config.LoadOptions
	args.Init()
	errs.PrintErr = textx.PrintErr
	ctx, cancel := context.WithCancel(context.Background())
	core.Ctx = ctx
	core.StopAll = cancel
	if dir, text, ok := testutil.HermeticDBConfig(); ok {
		args = config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: text}
	}
	snapshot, err := config.LoadRuntimeSpec(&args)
	if err != nil {
		return nil, nil, nil, err
	}
	config.LogOptions{}.Install(true)
	markets, err := exgmarket.NewMarkets(snapshot.View(), exgmarket.MarketOptions{})
	if err != nil {
		return nil, nil, nil, err
	}
	cfg := snapshot.View()
	storage, err := ormStorage.OpenStorage(ctx, cfg.Database, snapshot.DataDir())
	if err != nil {
		markets.Close()
		return nil, nil, nil, err
	}
	if err = storage.EnsureSchema(ctx, cfg.Database, schemas.RefSteps()); err != nil {
		storage.Close()
		markets.Close()
		return nil, nil, nil, err
	}
	return snapshot, markets, storage, nil
}

func TestSeriesWatcherOnSpiderSeriesKeepsDataSeriesRows(t *testing.T) {
	exs := &orm.Instrument{ID: 7, Scope: orm.ScopeCustom, Asset: banexg.AssetIndex, Symbol: "CPI_US"}
	row := &orm.DataSeries{
		Source:    "macro",
		Sid:       exs.ID,
		TimeMS:    100,
		EndMS:     200,
		TimeFrame: "1d",
		Closed:    true,
		Values:    map[string]any{"value": 3.14},
		Ins:       exs,
	}
	symbols := ormCatalog.NewCatalogForVenue("custom")
	if err := symbols.SetInstruments([]*orm.Instrument{exs}); err != nil {
		t.Fatalf("set runtime symbols: %v", err)
	}
	w := &SeriesWatcher{
		Deps: &data.RuntimeDeps{
			Env:          &rtenv.Env{Symbols: symbols},
			ExchangeName: "custom", MarketType: "macro"},
		Symbols: symbols,
		jobs: map[string]map[int32]*WatchJob{
			"ohlcv": {exs.ID: {TimeFrame: "1d", Ins: exs}},
		},
	}
	var got *spider.SeriesMsg
	w.OnDataMsg = func(msg *spider.SeriesMsg) { got = msg }

	w.onSpiderSeries(seriesFrame(t, spider.KindOHLCV, "custom", "macro", "CPI_US", exs.ID, 86400, 86400, []*orm.DataSeries{row}))

	if got == nil || len(got.Rows) != 1 {
		t.Fatalf("expected one data series row, got %+v", got)
	}
	if got.Rows[0].Source != "macro" || got.Rows[0].Values["value"] != 3.14 {
		t.Fatalf("unexpected data series row: %+v", got.Rows[0])
	}
}

type noFetchExchange struct {
	banexg.BanExchange
}

func (noFetchExchange) HasApi(string, string) bool { return false }

func (noFetchExchange) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "china", MarketType: banexg.MarketSpot}
}

type fetchExchange struct {
	banexg.BanExchange
}

func (fetchExchange) HasApi(string, string) bool { return true }

// OHLCV gap recovery has no process-wide exchange any more: the adapter must
// come from the explicit runtime dependencies and nothing else is consulted.
func TestAutoFetchOhlcvUsesExplicitRuntimeExchange(t *testing.T) {
	exs := &orm.Instrument{Scope: "china", Kind: orm.KindSpot, Symbol: "RATE_US"}
	const startMS, endMS = int64(1_700_000_000_000), int64(1_700_000_060_000)

	if _, _, err := data.AutoFetchOhlcv(nil, exs, "1m", startMS, endMS); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("nil runtime deps must be rejected, got %v", err)
	}
	if _, _, err := data.AutoFetchOhlcv(&data.RuntimeDeps{
		Env: &rtenv.Env{},
	}, exs, "1m", startMS, endMS); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("deps without an exchange must be rejected, got %v", err)
	}
	// An adapter that cannot fetch OHLCV skips recovery without touching storage.
	_, rows, err := data.AutoFetchOhlcv(&data.RuntimeDeps{
		Env:      &rtenv.Env{},
		Exchange: noFetchExchange{}}, exs, "1m", startMS, endMS)
	if err != nil || len(rows) != 0 {
		t.Fatalf("autoFetchOhlcv ignored the explicit exchange capability: rows=%v err=%v", rows, err)
	}
	// An adapter that can fetch proceeds to the explicit storage, which is absent here.
	if _, _, err = data.AutoFetchOhlcv(&data.RuntimeDeps{
		Env:      &rtenv.Env{},
		Exchange: fetchExchange{}}, exs, "1m", startMS, endMS); err == nil || err.Code != core.ErrDbConnFail {
		t.Fatalf("fetch-capable explicit exchange must reach explicit storage, got %v", err)
	}
}

// The live ingress assembles the spider's source bars into the bars of the watched timeframe with the runtime's
// own symbol state (the aggregation rule of the instrument comes from its catalog entry).
func TestLiveIngressAssemblyUsesExplicitSymbolState(t *testing.T) {
	const pair = "RATE_US"
	const startMS = int64(1_700_000_040_000)
	symbols := ormCatalog.NewCatalogForVenue("china")
	if err := symbols.SetInstruments([]*orm.Instrument{{
		ID: 2, Scope: "china", Kind: orm.KindSpot, Symbol: pair, AggRules: `{"rate":"avg"}`,
	}}); err != nil {
		t.Fatal(err)
	}
	exs := symbols.Get("china", pair)
	deps := &data.RuntimeDeps{
		Env: &rtenv.Env{Symbols: symbols},

		Exchange:     noFetchExchange{},
		ExchangeName: "china",
		MarketType:   "spot",
	}
	p := &LiveProvider{
		Deps:    deps,
		Symbols: symbols,
		SeriesWatcher: &SeriesWatcher{
			Deps:    deps,
			Symbols: symbols,
			jobs: map[string]map[int32]*WatchJob{
				"ohlcv": {exs.ID: {TimeFrame: "2m", Ins: exs, Since: startMS - 60_000}},
			},
		},
	}
	rows := []*orm.DataSeries{
		{Source: "rates", Sid: exs.ID, TimeMS: startMS, EndMS: startMS + 60_000, Values: map[string]any{"rate": 1.0}},
		{Source: "rates", Sid: exs.ID, TimeMS: startMS + 60_000, EndMS: startMS + 120_000, Values: map[string]any{"rate": 3.0}},
	}
	msg := &spider.SeriesMsg{NotifySeries: spider.NotifySeries{TFSecs: 60, Interval: 60, Rows: rows}, Sid: exs.ID, Stream: "ohlcv"}

	got := p.assembleSource(exs, msg)

	if got == nil || len(got.Rows) != 1 || got.TFSecs != 120 || got.Interval != 120 {
		t.Fatalf("expected one recovered aggregate of the watched timeframe, got %+v", got)
	}
	if got.Rows[0].Sid != exs.ID || got.Rows[0].Values["rate"] != 2.0 {
		t.Fatalf("aggregate used wrong symbol catalog: %+v", got.Rows[0])
	}
}

func TestSaveKlines(t *testing.T) {
	testutil.RequireIntegration(t)
	_, markets, storage, err := initApp()
	if err != nil {
		panic(err)
	}
	defer markets.Close()
	defer storage.Close()
	var arr []*banexg.Kline
	err_ := utils2.ReadJsonFile("testdata/btc_1m.json", &arr, utils2.JsonNumDefault)
	if err_ != nil {
		panic(err_)
	}
	sid := int32(-1)
	timeFrame := "1m"
	sess, conn, err := storage.Conn(context.Background())
	if err != nil {
		panic(err)
	}
	conn.Release()
	{
		sess, conn, err = storage.Conn(context.Background())
		if err != nil {
			panic(err)
		}
		_ = ormSeries.On(sess).DelKLineUn(context.Background(), sid, timeFrame)
		_ = ormSeries.On(sess).DelKInfo(context.Background(), sid, timeFrame)
		conn.Release()
	}
	symbols := ormCatalog.NewCatalogWithStorage(storage, nil, "")
	{
		sess, conn, err = storage.Conn(context.Background())
		if err != nil {
			panic(err)
		}
		exchanges, listErr := ormCatalog.On(sess).ListScopes(context.Background())
		if listErr != nil {
			panic(listErr)
		}
		for _, exgID := range exchanges {
			if err = ormCatalog.On(sess).WithCatalog(symbols).LoadVenue(context.Background(), exgID); err != nil {
				panic(err)
			}
		}
		conn.Release()
	}
	exs := symbols.BySID(sid)
	if exs == nil {
		t.Skipf("manual smoke test: the instrument master has no pre-seeded sid %d", sid)
	}
	for i, bar := range arr {
		sess, conn, err = storage.Conn(context.Background())
		if err != nil {
			panic(err)
		}
		_, err = ormSeries.On(sess).InsertKLinesAuto(context.Background(), timeFrame, exs, []*banexg.Kline{bar}, true)
		conn.Release()
		if i == 8 {
			break
		}
	}
}
