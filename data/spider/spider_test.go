package spider

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/pkg/banio"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type spiderTradeWatchExchange struct {
	banexg.Venue
	trades chan *banexg.Trade
}

type spiderIdentityExchange struct {
	banexg.Venue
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

	got, err := data.GapRecoverySymbol(symbols, &orm.Instrument{
		ID: 1, Scope: "china", Kind: orm.KindSpot, Symbol: pair,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != 2 {
		t.Fatalf("gap recovery symbol ID = %d, want explicit-state ID 2", got.ID)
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

func (s *fakeSpiderStorage) Prepare(context.Context, *data.RuntimeDeps) *errs.Error {
	s.prepareCalls++
	return s.err
}

func testSpiderDeps() *data.RuntimeDeps {
	return &data.RuntimeDeps{
		Env: &rtenv.Env{Core: &core.State{}, Clock: btime.NewClockState(true, nil), Config: config.NewSpec(&config.Config{}), Symbols: ormCatalog.NewCatalog(), Storage: ormStorage.NewStorage(nil, true, "spider:test")},
	}
}

func TestPrepareLiveSpiderSkipsActivationWithoutStartup(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	src := newStubRegistrySource("spider_no_callback_source")
	if err := catalog.RegisterDataSource(src); err != nil {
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
	if storage.prepareCalls != 1 || src.subscribeCount != 0 {
		t.Fatalf("prepare=%d subscriptions=%d, want one storage preparation and no activation", storage.prepareCalls, src.subscribeCount)
	}
}

func TestPrepareLiveSpiderActivatesSelectedSourcesOnce(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	alpha := newStubRegistrySource("spider_activation_alpha")
	beta := newStubRegistrySource("spider_activation_beta")
	for _, src := range []*stubSeriesSource{alpha, beta} {
		if err := catalog.RegisterDataSource(src); err != nil {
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
	job := &SaveSeries{Sid: row.Sid, TimeFrame: row.TimeFrame, Rows: []*orm.DataSeries{row}, Topic: banio.Topic{Kind: KindOHLCV, Venue: "test", Market: "spot", Symbol: "macro"}}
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
		func(context.Context, string, string) (*data.RuntimeDeps, func(), *errs.Error) {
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
		func(context.Context, string, string) (*data.RuntimeDeps, func(), *errs.Error) {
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
		func(_ context.Context, name, market string) (*data.RuntimeDeps, func(), *errs.Error) {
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

func (s *spiderIdentityExchange) WatchOHLCVs([][2]string, map[string]interface{}) (chan *banexg.PairTFKline, *errs.Error) {
	return nil, nil
}

func (s *spiderTradeWatchExchange) UnWatchTrades([]string, map[string]interface{}) *errs.Error {
	return nil
}
