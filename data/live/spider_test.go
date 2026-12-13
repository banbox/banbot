package live

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/banbox/banbot/banio"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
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
	symbols := orm.NewCatalogWithStorage(storage, nil, only.DataVenueID())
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
func initApp() (*config.Snapshot, *exg.Markets, *orm.Storage, *errs.Error) {
	var args config.CmdArgs
	args.Init()
	errs.PrintErr = textx.PrintErr
	ctx, cancel := context.WithCancel(context.Background())
	core.Ctx = ctx
	core.StopAll = cancel
	if dir, text, ok := testutil.HermeticDBConfig(); ok {
		args = config.CmdArgs{NoDefault: true, DataDir: dir, ConfigData: text}
	}
	snapshot, err := config.LoadRuntimeSnapshot(&args)
	if err != nil {
		return nil, nil, nil, err
	}
	args.SetLog(true)
	markets, err := exg.NewMarkets(snapshot.View(), exg.MarketOptions{})
	if err != nil {
		return nil, nil, nil, err
	}
	cfg := snapshot.View()
	storage, err := orm.OpenStorage(ctx, cfg.Database, snapshot.DataDir)
	if err != nil {
		markets.Close()
		return nil, nil, nil, err
	}
	if err = storage.EnsureSchema(ctx, cfg.Database); err != nil {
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
	raw, err := utils2.Marshal(spider.NotifySeries{TFSecs: 86400, Interval: 86400, Rows: []*orm.DataSeries{row}})
	if err != nil {
		t.Fatalf("marshal notify series: %v", err)
	}
	symbols := orm.NewCatalogForVenue("custom")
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

	w.onSpiderSeries(&banio.IOMsgRaw{Action: "ohlcv_custom_macro_CPI_US", Data: raw})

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

// The live ingress assembles the spider's source bars into the bars of the watched timeframe with the runtime's
// own symbol state (the aggregation rule of the instrument comes from its catalog entry).
func TestLiveIngressAssemblyUsesExplicitSymbolState(t *testing.T) {
	const pair = "RATE_US"
	const startMS = int64(1_700_000_040_000)
	symbols := orm.NewCatalogForVenue("china")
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
