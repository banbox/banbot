package data

import (
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type stubDataFeeder struct {
	sid          int32
	symbol       string
	states       []*pipeline.BarAssembler
	warmLog      *[]string
	onNewDataFn  func()
	onNewDataErr *errs.Error
	waitStarted  chan struct{}
	waitRelease  <-chan struct{}
	waitOnce     sync.Once
	warmStarted  chan struct{}
	warmRelease  <-chan struct{}
	warmOnce     sync.Once
}

func (f *stubDataFeeder) GetSymbol() string { return f.symbol }

func (f *stubDataFeeder) GetSid() int32 { return f.sid }

func (f *stubDataFeeder) GetStates() []*pipeline.BarAssembler {
	if f.waitStarted != nil {
		f.waitOnce.Do(func() { close(f.waitStarted) })
		<-f.waitRelease
	}
	return f.states
}

func (f *stubDataFeeder) OnNewData(int64, []*orm.DataSeries) (bool, *errs.Error) {
	if f.onNewDataFn != nil {
		f.onNewDataFn()
	}
	return false, f.onNewDataErr
}

func (f *stubDataFeeder) SubTfs(tfs []string, _ bool) []string { return tfs }

func (f *stubDataFeeder) WarmTfs(_ int64, tfNums map[string]int, _ *cliui.PrgBar) (int64, map[string][2]int, *errs.Error) {
	if f.warmStarted != nil {
		f.warmOnce.Do(func() { close(f.warmStarted) })
		<-f.warmRelease
	}
	if f.warmLog != nil {
		*f.warmLog = append(*f.warmLog, fmt.Sprintf("%s:%d", f.symbol, tfNums["1h"]))
	}
	return 0, nil, nil
}

// A provider without a websocket registry exposes no subscriptions: there is
// no process-wide job table to inherit from another runtime.
func TestProviderWithoutWsRegistryHasNoSubscriptions(t *testing.T) {
	other := engine.NewState()
	other.SetWsSubJobs(map[string]map[int32]map[*strat.StratJob]bool{
		core.WsSubTrade: {1: {&strat.StratJob{}: true}},
	})
	if got := other.WsJobs(nil).Pairs(core.WsSubTrade); len(got) != 1 {
		t.Fatalf("owning runtime pairs = %v, want one", got)
	}

	provider := &FeederSet{Deps: &RuntimeDeps{
		Env: &rtenv.Env{},
	}}
	if got := WsPairs(provider.WsRegistry(), core.WsSubTrade); len(got) != 0 {
		t.Fatalf("provider without a registry saw websocket pairs: %v", got)
	}
	bound := &FeederSet{WsSubs: engine.NewState().WsJobs(nil)}
	if got := bound.WsRegistry().Pairs(core.WsSubTrade); len(got) != 0 {
		t.Fatalf("provider inherited another runtime's websocket pairs: %v", got)
	}
}

func TestSubWarmPairsUsesStablePairOrder(t *testing.T) {
	var created, warmed []string
	// the sids are not in symbol order: the warmup order follows the symbols
	catalog, pairs := testPairs("SOL/USDT", "BTC/USDT", "ETH/USDT")
	p := &FeederSet{
		Deps: &RuntimeDeps{
			Env: &rtenv.Env{Symbols: catalog},
		},
		Holders: make(map[int32]IDataFeeder),
		WsSubs:  engine.NewState().WsJobs(nil),
		NewFeeder: func(ins *orm.Instrument, _ []string) (IDataFeeder, *errs.Error) {
			created = append(created, ins.Symbol)
			return &stubDataFeeder{sid: ins.ID, symbol: ins.Symbol, warmLog: &warmed}, nil
		},
	}
	items := map[int32]map[string]int{
		pairs[0].ID: {"1h": 10},
		pairs[1].ID: {"1h": 30},
		pairs[2].ID: {"1h": 20},
	}
	_, _, _, err := p.SubWarmPairs(items, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(created, []string{"BTC/USDT", "ETH/USDT", "SOL/USDT"}) ||
		!reflect.DeepEqual(warmed, []string{"BTC/USDT:30", "ETH/USDT:20", "SOL/USDT:10"}) {
		t.Fatalf("unstable warmup order: created=%v warmed=%v", created, warmed)
	}
}

func TestProviderSubWarmPairsSerializesWarmups(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	secondCreated := make(chan struct{})
	catalog, _ := testPairs("BTC/USDT", "ETH/USDT")
	provider := &FeederSet{
		Deps: &RuntimeDeps{
			Env: &rtenv.Env{Symbols: catalog},
		},
		Holders: make(map[int32]IDataFeeder),
		WsSubs:  engine.NewState().WsJobs(nil),
		NewFeeder: func(ins *orm.Instrument, _ []string) (IDataFeeder, *errs.Error) {
			feeder := &stubDataFeeder{sid: ins.ID, symbol: ins.Symbol}
			if ins.Symbol == "BTC/USDT" {
				feeder.warmLog = nil
				feeder.warmStarted = started
				feeder.warmRelease = release
			} else {
				close(secondCreated)
			}
			return feeder, nil
		},
	}
	firstDone := make(chan *errs.Error, 1)
	go func() {
		_, _, _, err := provider.SubWarmPairs(map[int32]map[string]int{1: {"1m": 1}}, false, nil)
		firstDone <- err
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("first warmup did not start")
	}
	secondDone := make(chan *errs.Error, 1)
	go func() {
		_, _, _, err := provider.SubWarmPairs(map[int32]map[string]int{2: {"1m": 1}}, false, nil)
		secondDone <- err
	}()
	select {
	case <-secondCreated:
		t.Fatal("second subscription interleaved with an active warmup")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	for _, done := range []<-chan *errs.Error{firstDone, secondDone} {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("serialized subscription did not finish")
		}
	}
	select {
	case <-secondCreated:
	default:
		t.Fatal("second subscription was not started")
	}
}

func TestSortedTimeframesUsesDurationThenName(t *testing.T) {
	got := SortedTimeframes(map[string]int{"4h": 1, "15m": 1, "1h": 1, "60m": 1})
	want := []string{"15m", "1h", "60m", "4h"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("timeframes = %v, want %v", got, want)
	}
}

// feederTestExchangeDeps binds a feeder to an explicit offline adapter; timeframe
// subscription resolves its alignment offsets through this adapter only.
func feederTestExchangeDeps(name, market string) *RuntimeDeps {
	return &RuntimeDeps{
		Env: &rtenv.Env{},

		Exchange:     &banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: name, MarketType: market}},
		ExchangeName: name,
		MarketType:   market,
	}
}

func TestSubTfsReusesStableMinimumAlias(t *testing.T) {
	for range 100 {
		feeder := &Feeder{
			Instrument: &orm.Instrument{Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
			Deps:       feederTestExchangeDeps("binance", banexg.MarketSpot),
			States: []*pipeline.BarAssembler{
				{TimeFrame: "900s", TFSecs: 900},
				{TimeFrame: "15m", TFSecs: 900},
			},
		}
		feeder.SubTfs([]string{"30m", "45m"}, true)
		if len(feeder.States) != 3 || feeder.States[0].TimeFrame != "15m" {
			t.Fatalf("states start with %v", feeder.States)
		}
	}
}

func TestDBSeriesFeederPhysicalConsumerAuthorization(t *testing.T) {
	symbol := &orm.Instrument{Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	deps := feederTestExchangeDeps("binance", banexg.MarketSpot)
	deps.Config = config.NewSpec(&config.Config{TimeRange: &config.TimeTuple{EndMS: 24 * 60 * 60 * 1000}})
	feeder := &DBSeriesFeeder{
		SeriesFeeder:   SeriesFeeder{Feeder: Feeder{Instrument: symbol, Deps: deps}},
		TfSeriesLoader: &TfSeriesLoader{EndMS: 1_700_000_000_000},
	}

	feeder.SubTfs([]string{"4h"}, false)
	if feeder.Timeframe != "1h" || feeder.Hour != nil || !feeder.AllowPhysicalRead ||
		feeder.PhysicalConsumerTimeframe != "4h" || len(feeder.States) != 2 || !feeder.States[0].PhysicalOnly {
		t.Fatalf("4h physical loader state=%#v timeframe=%q hour=%v physical=%v consumer=%q",
			feeder.States, feeder.Timeframe, feeder.Hour, feeder.AllowPhysicalRead, feeder.PhysicalConsumerTimeframe)
	}

	feeder.SubTfs([]string{"1h"}, true)
	if feeder.AllowPhysicalRead || feeder.PhysicalConsumerTimeframe != "" || feeder.States[0].PhysicalOnly {
		t.Fatalf("explicit 1h retained physical authorization: physical=%v consumer=%q state=%#v",
			feeder.AllowPhysicalRead, feeder.PhysicalConsumerTimeframe, feeder.States[0])
	}
}

// A timeframe that is no whole multiple of 1h (90m) cannot be assembled from the 1h loader: it must come from
// the finest bars, and must not require the loader by itself.
func TestSubTfsNonHourMultiples(t *testing.T) {
	symbol := &orm.Instrument{Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	for _, tc := range []struct {
		tfs, states []string
		coarse      bool
		consumer    string
	}{
		{[]string{"90m"}, []string{"90m"}, false, ""},
		{[]string{"20m", "90m"}, []string{"10m", "20m", "90m"}, false, ""},
		{[]string{"90m", "4h"}, []string{"30m", "1h", "90m", "4h"}, true, "4h"},
		{[]string{"32h"}, []string{"1h", "32h"}, true, "32h"},
	} {
		feeder := &Feeder{Instrument: symbol, Deps: feederTestExchangeDeps("binance", banexg.MarketSpot)}
		feeder.SubTfs(tc.tfs, false)
		var got []string
		for _, state := range feeder.States {
			got = append(got, state.TimeFrame)
		}
		consumer := ""
		if feeder.Hour != nil {
			consumer = feeder.Hour.PhysicalConsumerTimeframe
		}
		if !slices.Equal(got, tc.states) || (feeder.Hour != nil) != tc.coarse || consumer != tc.consumer {
			t.Fatalf("%v: states=%v coarse=%v consumer=%q", tc.tfs, got, feeder.Hour != nil, consumer)
		}
	}
}
