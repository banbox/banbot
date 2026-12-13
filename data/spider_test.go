package data

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/banio"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	ormSeries "github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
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
	deps := &RuntimeDeps{
		Env: &rtenv.Env{Core: state, Clock: btime.NewClockState(false, nil), Config: snapshot, Symbols: symbols, Markets: markets},

		Market: marketstate.NewMarketState(),
	}
	client, err := NewSeriesWatcher(deps, spiderAddr)
	if err != nil {
		panic(err)
	}
	client.OnDataMsg = func(msg *SeriesMsg) {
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
func initApp() (*config.Snapshot, *exg.Markets, *ormStorage.Storage, *errs.Error) {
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
	storage, err := ormStorage.OpenStorage(ctx, cfg.Database, snapshot.DataDir)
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
	raw, err := utils2.Marshal(NotifySeries{TFSecs: 86400, Interval: 86400, Rows: []*orm.DataSeries{row}})
	if err != nil {
		t.Fatalf("marshal notify series: %v", err)
	}
	symbols := ormCatalog.NewCatalogForVenue("custom")
	if err := symbols.SetInstruments([]*orm.Instrument{exs}); err != nil {
		t.Fatalf("set runtime symbols: %v", err)
	}
	w := &SeriesWatcher{
		deps: &RuntimeDeps{
			Env:          &rtenv.Env{Symbols: symbols},
			ExchangeName: "custom", MarketType: "macro"},
		symbols: symbols,
		jobs: map[string]map[int32]*WatchJob{
			"ohlcv": {exs.ID: {TimeFrame: "1d", Ins: exs}},
		},
	}
	var got *SeriesMsg
	w.OnDataMsg = func(msg *SeriesMsg) { got = msg }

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

type fetchExchange struct {
	banexg.BanExchange
}

func (fetchExchange) HasApi(string, string) bool { return true }

type spiderTradeWatchExchange struct {
	banexg.BanExchange
	trades chan *banexg.Trade
}

type spiderIdentityExchange struct {
	banexg.BanExchange
	name   string
	market string
	jobs   [][2]string
}

func (s *spiderIdentityExchange) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: s.name, MarketType: s.market}
}

func (s *spiderIdentityExchange) UnWatchOHLCVs(jobs [][2]string, _ map[string]interface{}) *errs.Error {
	s.jobs = append(s.jobs, jobs...)
	return nil
}

func (s *spiderTradeWatchExchange) WatchTrades([]string, map[string]interface{}) (chan *banexg.Trade, *errs.Error) {
	return s.trades, nil
}

func TestGapRecoverySymbolUsesExplicitStateWithoutLegacyFacade(t *testing.T) {
	const pair = "RATE_US"
	symbols := ormCatalog.NewCatalogForVenue("china")
	if err := symbols.SetInstruments([]*orm.Instrument{{
		ID: 2, Scope: "china", Kind: orm.KindSpot, Symbol: pair,
	}}); err != nil {
		t.Fatal(err)
	}

	got, err := gapRecoverySymbol(symbols, &orm.Instrument{
		ID: 1, Scope: "china", Kind: orm.KindSpot, Symbol: pair,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != 2 {
		t.Fatalf("gap recovery symbol ID = %d, want explicit-state ID 2", got.ID)
	}
}

// OHLCV gap recovery has no process-wide exchange any more: the adapter must
// come from the explicit runtime dependencies and nothing else is consulted.
func TestAutoFetchOhlcvUsesExplicitRuntimeExchange(t *testing.T) {
	exs := &orm.Instrument{Scope: "china", Kind: orm.KindSpot, Symbol: "RATE_US"}
	const startMS, endMS = int64(1_700_000_000_000), int64(1_700_000_060_000)

	if _, _, err := autoFetchOhlcv(nil, exs, "1m", startMS, endMS); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("nil runtime deps must be rejected, got %v", err)
	}
	if _, _, err := autoFetchOhlcv(&RuntimeDeps{
		Env: &rtenv.Env{},
	}, exs, "1m", startMS, endMS); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("deps without an exchange must be rejected, got %v", err)
	}
	// An adapter that cannot fetch OHLCV skips recovery without touching storage.
	_, rows, err := autoFetchOhlcv(&RuntimeDeps{
		Env:      &rtenv.Env{},
		Exchange: noFetchExchange{}}, exs, "1m", startMS, endMS)
	if err != nil || len(rows) != 0 {
		t.Fatalf("autoFetchOhlcv ignored the explicit exchange capability: rows=%v err=%v", rows, err)
	}
	// An adapter that can fetch proceeds to the explicit storage, which is absent here.
	if _, _, err = autoFetchOhlcv(&RuntimeDeps{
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
	deps := &RuntimeDeps{
		Env: &rtenv.Env{Symbols: symbols},

		Exchange:     noFetchExchange{},
		ExchangeName: "china",
		MarketType:   "spot",
	}
	p := &LiveProvider{
		deps:    deps,
		symbols: symbols,
		SeriesWatcher: &SeriesWatcher{
			deps:    deps,
			symbols: symbols,
			jobs: map[string]map[int32]*WatchJob{
				"ohlcv": {exs.ID: {TimeFrame: "2m", Ins: exs, Since: startMS - 60_000}},
			},
		},
	}
	rows := []*orm.DataSeries{
		{Source: "rates", Sid: exs.ID, TimeMS: startMS, EndMS: startMS + 60_000, Values: map[string]any{"rate": 1.0}},
		{Source: "rates", Sid: exs.ID, TimeMS: startMS + 60_000, EndMS: startMS + 120_000, Values: map[string]any{"rate": 3.0}},
	}
	msg := &SeriesMsg{NotifySeries: NotifySeries{TFSecs: 60, Interval: 60, Rows: rows}, Sid: exs.ID, Stream: "ohlcv"}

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
		_ = ormSeries.On(sess).DelKLineUn(sid, timeFrame)
		_ = ormSeries.On(sess).DelKInfo(sid, timeFrame)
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
			if err = ormCatalog.On(sess).WithCatalog(symbols).LoadVenue(exgID); err != nil {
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
		_, err = ormSeries.On(sess).InsertKLinesAuto(timeFrame, exs, []*banexg.Kline{bar}, true)
		conn.Release()
		if i == 8 {
			break
		}
	}
}

func TestLiveSpidersKeepQueuesAndShutdownIndependent(t *testing.T) {
	newServer := func() *banio.ServerIO {
		return banio.NewServerIO("", "")
	}
	first := NewLiveSpider(newServer(), nil, nil)
	second := NewLiveSpider(newServer(), nil, nil)
	if first.writeQ == second.writeQ || first.sidMap == nil || second.sidMap == nil {
		t.Fatal("spiders shared mutable queue or pending-series state")
	}
	first.workers.Add(1)
	go first.consumeSeriesWriteQ(1)
	second.workers.Add(1)
	go second.consumeSeriesWriteQ(1)
	first.Stop()
	first.Join()
	select {
	case <-second.ctx.Done():
		t.Fatal("stopping first spider cancelled second spider")
	default:
	}
	second.Stop()
	second.Join()
}

type fakeSpiderStorage struct {
	prepareCalls int
	err          *errs.Error
}

func (s *fakeSpiderStorage) Prepare(context.Context, *RuntimeDeps) *errs.Error {
	s.prepareCalls++
	return s.err
}

func testSpiderDeps() *RuntimeDeps {
	return &RuntimeDeps{
		Env: &rtenv.Env{Core: &core.State{}, Clock: btime.NewClockState(true, nil), Config: config.NewSnapshot(&config.Config{}), Symbols: ormCatalog.NewCatalog(), Storage: ormStorage.NewStorage(nil, true, "spider:test")},
	}
}

func TestPrepareLiveSpiderSkipsActivationWithoutStartup(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	source := newStubRegistrySource("spider_no_callback_source")
	if err := catalog.RegisterDataSource(source); err != nil {
		t.Fatal(err)
	}
	storage := &fakeSpiderStorage{}
	spider, err := prepareLiveSpider(context.Background(), &banio.ServerIO{Data: map[string]string{}, DataExp: map[string]int64{}},
		testSpiderDeps(), nil, nil, storage)
	if err != nil {
		t.Fatal(err)
	}
	spider.Stop()
	spider.Join()
	if storage.prepareCalls != 1 || source.subscribeCount != 0 {
		t.Fatalf("prepare=%d subscriptions=%d, want one storage preparation and no activation", storage.prepareCalls, source.subscribeCount)
	}
}

func TestPrepareLiveSpiderActivatesSelectedSourcesOnce(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	alpha := newStubRegistrySource("spider_activation_alpha")
	beta := newStubRegistrySource("spider_activation_beta")
	for _, source := range []*stubSeriesSource{alpha, beta} {
		if err := catalog.RegisterDataSource(source); err != nil {
			t.Fatal(err)
		}
	}
	storage := &fakeSpiderStorage{}
	spider, err := prepareLiveSpider(context.Background(), &banio.ServerIO{Data: map[string]string{}, DataExp: map[string]int64{}},
		testSpiderDeps(), nil, func(ctx context.Context, _ *LiveSpider) error {
			_, err := catalog.ActivateDataSources(ctx, []*series.DataSub{
				{Source: alpha.info.Name, Ins: &orm.Instrument{ID: 101}, TimeFrame: alpha.info.TimeFrame},
				{Source: beta.info.Name, Ins: &orm.Instrument{ID: 202}, TimeFrame: beta.info.TimeFrame},
				{Source: alpha.info.Name, Ins: &orm.Instrument{ID: 303}, TimeFrame: alpha.info.TimeFrame},
			}, stubDataSink{})
			return err
		}, storage)
	if err != nil {
		t.Fatal(err)
	}
	spider.Stop()
	spider.Join()
	if storage.prepareCalls != 1 || alpha.subscribeCount != 1 || beta.subscribeCount != 1 ||
		len(alpha.subscribedSubs) != 1 || len(alpha.subscribedSubs[0]) != 2 ||
		len(beta.subscribedSubs) != 1 || len(beta.subscribedSubs[0]) != 1 {
		t.Fatalf("unexpected typed startup activation: prepare=%d alpha=%+v beta=%+v", storage.prepareCalls, alpha.subscribedSubs, beta.subscribedSubs)
	}
}

func TestLiveSpiderQueuePreservesCompleteDataSeries(t *testing.T) {
	spider := NewLiveSpider(&banio.ServerIO{Data: map[string]string{}, DataExp: map[string]int64{}}, nil,
		nil)
	row := &orm.DataSeries{Source: "macro", Sid: 7, TimeMS: 100, EndMS: 200, TimeFrame: "1d", Closed: true,
		Values: map[string]any{"value": 3.14}, Ins: &orm.Instrument{ID: 7, Symbol: "CPI_US"}}
	job := &SaveSeries{Sid: row.Sid, TimeFrame: row.TimeFrame, Rows: []*orm.DataSeries{row}, MsgAction: "ohlcv_macro"}
	spider.writeQ <- job
	got := <-spider.writeQ
	if got.Rows[0] != row || got.Rows[0].Values["value"] != 3.14 || got.Rows[0].Ins != row.Ins {
		t.Fatalf("spider queue changed data series fields: %#v", got.Rows[0])
	}
}

func TestLiveSpiderStopJoinsActualWatchAndPersistenceWorkers(t *testing.T) {
	server := &banio.ServerIO{Data: map[string]string{}, DataExp: map[string]int64{}}
	spider := NewLiveSpider(server, nil, nil)
	spider.workers.Add(1)
	go spider.consumeSeriesWriteQ(1)
	miner := &Miner{
		spider: spider, ExgName: "test", Market: banexg.MarketSpot,
		exchange: &spiderTradeWatchExchange{trades: make(chan *banexg.Trade)}, Trades: NewPairSubs(),
		retryWaits: btime.NewRetryWaits(0, nil),
	}
	miner.watchTrades([]string{"BTC/USDT"})
	done := make(chan struct{})
	go func() {
		spider.Stop()
		spider.Join()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("spider Stop/Join did not wait for blocked watch and persistence workers")
	}
}

func TestLiveSpiderJoinDefersMinerCleanupUntilWorkersExit(t *testing.T) {
	release := make(chan struct{})
	cleaned := make(chan struct{}, 2)
	spider := NewLiveSpider(&banio.ServerIO{Data: map[string]string{}, DataExp: map[string]int64{}}, nil, nil)
	spider.miners["test:spot"] = &Miner{cleanup: func() { cleaned <- struct{}{} }}
	spider.workers.Add(1)
	go func() {
		defer spider.workers.Done()
		<-release
	}()

	spider.Stop()
	select {
	case <-cleaned:
		t.Fatal("Stop cleaned miner runtime before worker exit")
	default:
	}
	joined := make(chan struct{})
	go func() {
		spider.Join()
		close(joined)
	}()
	select {
	case <-cleaned:
		t.Fatal("Join cleaned miner runtime before worker exit")
	case <-joined:
		t.Fatal("Join returned before worker exit")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	select {
	case <-joined:
	case <-time.After(time.Second):
		t.Fatal("Join did not finish after worker exit")
	}
	select {
	case <-cleaned:
	case <-time.After(time.Second):
		t.Fatal("Join did not clean miner runtime")
	}
	spider.Join()
	select {
	case <-cleaned:
		t.Fatal("miner runtime cleanup was not idempotent")
	default:
	}
}

func TestLiveSpiderStopRejectsRacingMinerCreation(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	cleaned := make(chan struct{}, 1)
	spider := NewLiveSpider(&banio.ServerIO{Data: map[string]string{}, DataExp: map[string]int64{}}, nil,
		func(context.Context, string, string) (*RuntimeDeps, func(), *errs.Error) {
			close(started)
			<-release
			return nil, func() { cleaned <- struct{}{} }, nil
		})
	created := make(chan *Miner, 1)
	go func() { created <- spider.getMiner("test", banexg.MarketSpot) }()
	<-started
	joined := make(chan struct{})
	go func() {
		spider.Stop()
		spider.Join()
		close(joined)
	}()
	close(release)
	if miner := <-created; miner != nil {
		t.Fatalf("miner created after Spider.Stop: %#v", miner)
	}
	select {
	case <-cleaned:
	case <-time.After(time.Second):
		t.Fatal("racing miner runtime cleanup was not called")
	}
	select {
	case <-joined:
	case <-time.After(time.Second):
		t.Fatal("Spider Stop/Join blocked on racing miner creation")
	}
}

func TestPairSubsConcurrentSubscribeClaimsPairsOnce(t *testing.T) {
	subs := NewPairSubs()
	const workers = 32
	var wait sync.WaitGroup
	results := make(chan []string, workers)
	for range workers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			results <- subs.GetNewSubs([]string{"BTC/USDT", "ETH/USDT"})
		}()
	}
	wait.Wait()
	close(results)
	claimed := make(map[string]int)
	for pairs := range results {
		for _, pair := range pairs {
			claimed[pair]++
		}
	}
	if claimed["BTC/USDT"] != 1 || claimed["ETH/USDT"] != 1 || subs.Len() != 2 {
		t.Fatalf("concurrent subscription claims = %#v, size=%d", claimed, subs.Len())
	}
}

func TestNewMinerRejectsMismatchedRuntimeIdentityAndCleansUp(t *testing.T) {
	cleaned := false
	spider := NewLiveSpider(&banio.ServerIO{Data: map[string]string{}, DataExp: map[string]int64{}}, testSpiderDeps(),
		func(context.Context, string, string) (*RuntimeDeps, func(), *errs.Error) {
			deps := testSpiderDeps()
			deps.Exchange = &spiderIdentityExchange{name: "other", market: banexg.MarketSpot}
			deps.ExchangeName, deps.MarketType = "other", banexg.MarketSpot
			return deps, func() { cleaned = true }, nil
		})
	if miner, err := newMiner(spider, "expected", banexg.MarketSpot); err == nil || miner != nil {
		t.Fatalf("newMiner accepted mismatched runtime identity: miner=%#v err=%v", miner, err)
	}
	if !cleaned {
		t.Fatal("newMiner did not clean up rejected runtime")
	}
}

func TestNewMinerKeepsRetryBackoffPerMiner(t *testing.T) {
	spider := NewLiveSpider(&banio.ServerIO{Data: map[string]string{}, DataExp: map[string]int64{}}, testSpiderDeps(),
		func(_ context.Context, name, market string) (*RuntimeDeps, func(), *errs.Error) {
			deps := testSpiderDeps()
			deps.Exchange = &spiderIdentityExchange{name: name, market: market}
			deps.ExchangeName, deps.MarketType = name, market
			return deps, nil, nil
		})
	first, err := newMiner(spider, "first", banexg.MarketSpot)
	if err != nil {
		t.Fatal(err)
	}
	second, err := newMiner(spider, "second", banexg.MarketSpot)
	if err != nil {
		t.Fatal(err)
	}
	if first.retryWaits == second.retryWaits {
		t.Fatal("miners share retry backoff state")
	}
}

func TestMinerUnSubPairsBuildsOnlyRealOHLCVJobs(t *testing.T) {
	exchange := &spiderIdentityExchange{}
	miner := &Miner{exchange: exchange, KLines: NewPairSubs()}
	miner.KLines.Set("BTC/USDT", "ETH/USDT")
	if err := miner.UnSubPairs(core.WsSubKLine, "BTC/USDT", "ETH/USDT"); err != nil {
		t.Fatal(err)
	}
	if len(exchange.jobs) != 2 || exchange.jobs[0][0] == "" || exchange.jobs[1][0] == "" {
		t.Fatalf("unexpected OHLCV unsubscribe jobs: %#v", exchange.jobs)
	}
}
