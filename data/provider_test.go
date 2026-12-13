package data

import (
	"fmt"
	"math"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/data/replay"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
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
	other := strat.NewState()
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
	bound := &FeederSet{WsSubs: strat.NewState().WsJobs(nil)}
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
		WsSubs:  strat.NewState().WsJobs(nil),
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
		WsSubs:  strat.NewState().WsJobs(nil),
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

		Exchange:     exg.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: name, MarketType: market}}),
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

func (f *stubHistFeeder) GetBatch() replay.Batch {
	if f.index >= len(f.times) {
		return nil
	}
	name := f.name
	if name == "" {
		name = f.symbol
	}
	return histFeederBatch{symbol: name, timeMS: f.times[f.index]}
}

func (f *stubHistFeeder) RunBatch(batch replay.Batch) *errs.Error {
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

// barOrderTestDeps selects the replay ordering mode explicitly: backtests hash
// same-bar symbols with the configured seed, other modes keep symbol order.
func barOrderTestDeps(backtest bool, seed uint64) *RuntimeDeps {
	return &RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBy(backtest, false))), Config: config.NewSnapshotWithDirs(&config.Config{BTBarOrderSeed: seed}, "", "")},
	}
}

func replaySymbolOrder(t *testing.T, deps *RuntimeDeps, symbols []string, times []int64) []histFeederBatch {
	var runs []histFeederBatch
	feeders := make([]replay.IHistFeeder, 0, len(symbols))
	for _, sym := range symbols {
		feeders = append(feeders, &stubHistFeeder{symbol: sym, times: times, runs: &runs})
	}
	if err := replay.RunHistFeeders(deps, func() []replay.IHistFeeder { return feeders }, make(chan int, 1), nil); err != nil {
		t.Fatalf("RunHistFeeders returned error: %v", err)
	}
	return runs
}

// issue 112: backtests order same-bar symbols by hash(bar time, symbol, seed): reproducible, not alphabetical,
// independent of the input slice order and roughly uniform in "who is first".
func TestRunHistFeedersNeutralBarPriority(t *testing.T) {
	deps := barOrderTestDeps(true, 0)
	var symbols []string
	for i := 0; i < 24; i++ {
		symbols = append(symbols, fmt.Sprintf("S%02d/USDT", i))
	}
	times := make([]int64, 1000)
	for i := range times {
		times[i] = int64(i+1) * 900000
	}
	base := replaySymbolOrder(t, deps, symbols, times)
	rev := slices.Clone(symbols)
	slices.Reverse(rev)
	for i := 0; i < 20; i++ {
		if got := replaySymbolOrder(t, deps, rev, times); !reflect.DeepEqual(got, base) {
			t.Fatalf("run %d differs from baseline", i)
		}
	}
	first := map[string]int{}
	for i := 0; i < len(base); i += len(symbols) {
		first[base[i].symbol]++
	}
	if len(first) != len(symbols) {
		t.Fatalf("only %d of %d symbols ever first: %v", len(first), len(symbols), first)
	}
	exp := float64(len(times)) / float64(len(symbols))
	var chi float64
	for _, sym := range symbols {
		d := float64(first[sym]) - exp
		chi += d * d / exp
	}
	// df=23: 99.9% quantile is 49.7
	if chi > 49.7 {
		t.Fatalf("first-place counts not uniform, chi2=%.1f: %v", chi, first)
	}
	// seed changes the order
	if got := replaySymbolOrder(t, barOrderTestDeps(true, 7), symbols, times); reflect.DeepEqual(got, base) {
		t.Fatal("seed has no effect")
	}
}

// non-backtest keeps symbol-ascending order
func TestRunHistFeedersLiveKeepsSymbolOrder(t *testing.T) {
	runs := replaySymbolOrder(t, barOrderTestDeps(false, 0), []string{"c", "b", "a"}, []int64{100})
	if runs[0].symbol != "a" || runs[1].symbol != "b" || runs[2].symbol != "c" {
		t.Fatalf("got %v", runs)
	}
}
