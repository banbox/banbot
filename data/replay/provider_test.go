package replay

import (
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// feederTestExchangeDeps binds a feeder to an explicit offline adapter; timeframe
// subscription resolves its alignment offsets through this adapter only.
func feederTestExchangeDeps(name, market string) *data.RuntimeDeps {
	return &data.RuntimeDeps{
		Env: &rtenv.Env{},

		Exchange:     exg.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: name, MarketType: market}}),
		ExchangeName: name,
		MarketType:   market,
	}
}

func TestDBSeriesFeederPhysicalConsumerAuthorization(t *testing.T) {
	symbol := &orm.Instrument{Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	deps := feederTestExchangeDeps("binance", banexg.MarketSpot)
	deps.Config = config.NewSnapshot(&config.Config{TimeRange: &config.TimeTuple{EndMS: 24 * 60 * 60 * 1000}})
	feeder := &DBSeriesFeeder{
		SeriesFeeder:   data.SeriesFeeder{Feeder: data.Feeder{Instrument: symbol, deps: deps}},
		TfSeriesLoader: &data.TfSeriesLoader{EndMS: 1_700_000_000_000},
	}

	feeder.SubTfs([]string{"4h"}, false)
	if feeder.Timeframe != "1h" || feeder.hour != nil || !feeder.allowPhysicalRead ||
		feeder.physicalConsumerTimeframe != "4h" || len(feeder.States) != 2 || !feeder.States[0].PhysicalOnly {
		t.Fatalf("4h physical loader state=%#v timeframe=%q hour=%v physical=%v consumer=%q",
			feeder.States, feeder.Timeframe, feeder.hour, feeder.allowPhysicalRead, feeder.physicalConsumerTimeframe)
	}

	feeder.SubTfs([]string{"1h"}, true)
	if feeder.allowPhysicalRead || feeder.physicalConsumerTimeframe != "" || feeder.States[0].PhysicalOnly {
		t.Fatalf("explicit 1h retained physical authorization: physical=%v consumer=%q state=%#v",
			feeder.allowPhysicalRead, feeder.physicalConsumerTimeframe, feeder.States[0])
	}
}

func TestHistProviderMakeFeedersUsesStableCategoryAndKeyOrder(t *testing.T) {
	symbol := &orm.Instrument{ID: 1, Symbol: "SAME/USDT", Base: "SAME", Quote: "USDT"}
	holderA := &DBSeriesFeeder{SeriesFeeder: data.SeriesFeeder{Feeder: data.Feeder{Instrument: symbol}}}
	holderZ := &DBSeriesFeeder{SeriesFeeder: data.SeriesFeeder{Feeder: data.Feeder{Instrument: symbol}}}
	tradeA, tradeZ := &TradeFeeder{Instrument: symbol}, &TradeFeeder{Instrument: symbol}
	seriesA := &HistSeriesFeeder{info: &orm.SeriesInfo{Name: "macro", TimeFrame: "1m"}, target: symbol}
	seriesZ := &HistSeriesFeeder{info: &orm.SeriesInfo{Name: "macro", TimeFrame: "1m"}, target: symbol}
	provider := &HistProvider{
		FeederSet: data.FeederSet{holders: map[int32]data.IDataFeeder{2: holderZ, 1: holderA}},
		trades:    map[int32]*TradeFeeder{2: tradeZ, 1: tradeA},
		series:    map[string]*HistSeriesFeeder{"z": seriesZ, "a": seriesA},
	}
	got := provider.makeFeeders()
	want := []IHistFeeder{holderA, holderZ, tradeA, tradeZ, seriesA, seriesZ}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unstable feeder order: got %v, want %v", got, want)
	}
}

type histFeederBatch struct {
	symbol string
	timeMS int64
}

func (b histFeederBatch) TimeMS() int64 {
	return b.timeMS
}

type stubHistFeeder struct {
	name   string
	symbol string
	times  []int64
	index  int
	runs   *[]histFeederBatch
	onRun  func()
}

func (f *stubHistFeeder) getNextMS() int64 {
	if f.index >= len(f.times) {
		return math.MaxInt64
	}
	return f.times[f.index]
}

func (f *stubHistFeeder) SetSeek(int64) {}

func (f *stubHistFeeder) SetEndMS(int64) {}

func (f *stubHistFeeder) GetBatch() Batch {
	if f.index >= len(f.times) {
		return nil
	}
	name := f.name
	if name == "" {
		name = f.symbol
	}
	return histFeederBatch{symbol: name, timeMS: f.times[f.index]}
}

func (f *stubHistFeeder) RunBatch(batch Batch) *errs.Error {
	*f.runs = append(*f.runs, batch.(histFeederBatch))
	if f.onRun != nil {
		f.onRun()
	}
	return nil
}

func (f *stubHistFeeder) CallNext() {
	f.index++
}

func (f *stubHistFeeder) Type() string {
	return "stub"
}

func (f *stubHistFeeder) GetSymbol() string {
	return f.symbol
}

func TestRunHistFeedersRotatesExactTies(t *testing.T) {
	var runs []histFeederBatch
	feeders := []IHistFeeder{
		&stubHistFeeder{name: "first", symbol: "same", times: []int64{100, 100}, runs: &runs},
		&stubHistFeeder{name: "second", symbol: "same", times: []int64{100, 100}, runs: &runs},
	}

	err := RunHistFeeders(&data.RuntimeDeps{
		Env: &rtenv.Env{},
	}, func() []IHistFeeder { return feeders }, make(chan int, 1), nil)
	if err != nil {
		t.Fatalf("RunHistFeeders returned error: %v", err)
	}

	want := []histFeederBatch{
		{symbol: "first", timeMS: 100},
		{symbol: "second", timeMS: 100},
		{symbol: "first", timeMS: 100},
		{symbol: "second", timeMS: 100},
	}
	if !reflect.DeepEqual(runs, want) {
		t.Fatalf("unexpected exact-tie order: got %v, want %v", runs, want)
	}
}

func TestRunHistFeedersOrdersByTimeAndSymbol(t *testing.T) {
	var runs []histFeederBatch
	feeders := []IHistFeeder{
		&stubHistFeeder{symbol: "z", times: []int64{100, 300}, runs: &runs},
		&stubHistFeeder{symbol: "a", times: []int64{100, 200}, runs: &runs},
	}

	err := RunHistFeeders(&data.RuntimeDeps{
		Env: &rtenv.Env{},
	}, func() []IHistFeeder { return feeders }, make(chan int, 1), nil)
	if err != nil {
		t.Fatalf("RunHistFeeders returned error: %v", err)
	}

	want := []histFeederBatch{
		{symbol: "a", timeMS: 100},
		{symbol: "z", timeMS: 100},
		{symbol: "a", timeMS: 200},
		{symbol: "z", timeMS: 300},
	}
	if !reflect.DeepEqual(runs, want) {
		t.Fatalf("unexpected replay order: got %v, want %v", runs, want)
	}
}

func TestRunHistFeedersRebuildsHeapOnNewVersion(t *testing.T) {
	versions := make(chan int, 1)
	var runs []histFeederBatch
	base := &stubHistFeeder{symbol: "base", times: []int64{100, 300}, runs: &runs}
	added := &stubHistFeeder{symbol: "added", times: []int64{200}, runs: &runs}
	base.onRun = func() {
		base.onRun = nil
		versions <- 1
	}
	makeCalls := 0

	err := RunHistFeeders(&data.RuntimeDeps{
		Env: &rtenv.Env{},
	}, func() []IHistFeeder {
		makeCalls++
		if makeCalls == 1 {
			return []IHistFeeder{base}
		}
		return []IHistFeeder{base, added}
	}, versions, nil)
	if err != nil {
		t.Fatalf("RunHistFeeders returned error: %v", err)
	}

	want := []histFeederBatch{
		{symbol: "base", timeMS: 100},
		{symbol: "added", timeMS: 200},
		{symbol: "base", timeMS: 300},
	}
	if makeCalls != 2 || !reflect.DeepEqual(runs, want) {
		t.Fatalf("unexpected version reload: calls=%d, got %v, want %v", makeCalls, runs, want)
	}
}

func TestRunHistFeedersHandlesEmptyFeeders(t *testing.T) {
	err := RunHistFeeders(&data.RuntimeDeps{
		Env: &rtenv.Env{},
	}, func() []IHistFeeder { return nil }, make(chan int, 1), nil)
	if err != nil {
		t.Fatalf("RunHistFeeders returned error: %v", err)
	}
}

func TestRunHistFeedersWithRuntimeDepsRejectsNilDeps(t *testing.T) {
	err := RunHistFeeders(nil, func() []IHistFeeder { return nil }, make(chan int, 1), nil)
	if err == nil || !strings.Contains(err.Error(), "runtime dependencies") {
		t.Fatalf("nil runtime dependencies error = %v, want explicit dependency error", err)
	}
}

// barOrderTestDeps selects the replay ordering mode explicitly: backtests hash
// same-bar symbols with the configured seed, other modes keep symbol order.
func barOrderTestDeps(backtest bool, seed uint64) *data.RuntimeDeps {
	return &data.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBy(backtest, false))), Config: config.NewSnapshotWithDirs(&config.Config{BTBarOrderSeed: seed}, "", "")},
	}
}
