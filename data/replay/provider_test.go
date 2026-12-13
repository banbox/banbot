package replay

import (
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg/errs"
)

func TestHistProviderMakeFeedersUsesStableCategoryAndKeyOrder(t *testing.T) {
	symbol := &orm.Instrument{ID: 1, Symbol: "SAME/USDT", Base: "SAME", Quote: "USDT"}
	holderA := &data.DBSeriesFeeder{SeriesFeeder: data.SeriesFeeder{Feeder: data.Feeder{Instrument: symbol}}}
	holderZ := &data.DBSeriesFeeder{SeriesFeeder: data.SeriesFeeder{Feeder: data.Feeder{Instrument: symbol}}}
	tradeA, tradeZ := &TradeFeeder{Instrument: symbol}, &TradeFeeder{Instrument: symbol}
	seriesA := &HistSeriesFeeder{info: &orm.SeriesInfo{Name: "macro", TimeFrame: "1m"}, target: symbol}
	seriesZ := &HistSeriesFeeder{info: &orm.SeriesInfo{Name: "macro", TimeFrame: "1m"}, target: symbol}
	provider := &HistProvider{
		FeederSet: data.FeederSet{Holders: map[int32]data.IDataFeeder{2: holderZ, 1: holderA}},
		trades:    map[int32]*TradeFeeder{2: tradeZ, 1: tradeA},
		series:    map[string]*HistSeriesFeeder{"z": seriesZ, "a": seriesA},
	}
	got := provider.makeFeeders()
	want := []data.IHistFeeder{holderA, holderZ, tradeA, tradeZ, seriesA, seriesZ}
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

func (f *stubHistFeeder) GetNextMS() int64 {
	if f.index >= len(f.times) {
		return math.MaxInt64
	}
	return f.times[f.index]
}

func (f *stubHistFeeder) SetSeek(int64) {}

func (f *stubHistFeeder) SetEndMS(int64) {}

func (f *stubHistFeeder) GetBatch() data.Batch {
	if f.index >= len(f.times) {
		return nil
	}
	name := f.name
	if name == "" {
		name = f.symbol
	}
	return histFeederBatch{symbol: name, timeMS: f.times[f.index]}
}

func (f *stubHistFeeder) RunBatch(batch data.Batch) *errs.Error {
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
	feeders := []data.IHistFeeder{
		&stubHistFeeder{name: "first", symbol: "same", times: []int64{100, 100}, runs: &runs},
		&stubHistFeeder{name: "second", symbol: "same", times: []int64{100, 100}, runs: &runs},
	}

	err := RunHistFeeders(&data.RuntimeDeps{
		Env: &rtenv.Env{},
	}, func() []data.IHistFeeder { return feeders }, make(chan int, 1), nil)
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
	feeders := []data.IHistFeeder{
		&stubHistFeeder{symbol: "z", times: []int64{100, 300}, runs: &runs},
		&stubHistFeeder{symbol: "a", times: []int64{100, 200}, runs: &runs},
	}

	err := RunHistFeeders(&data.RuntimeDeps{
		Env: &rtenv.Env{},
	}, func() []data.IHistFeeder { return feeders }, make(chan int, 1), nil)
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
	}, func() []data.IHistFeeder {
		makeCalls++
		if makeCalls == 1 {
			return []data.IHistFeeder{base}
		}
		return []data.IHistFeeder{base, added}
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
	}, func() []data.IHistFeeder { return nil }, make(chan int, 1), nil)
	if err != nil {
		t.Fatalf("RunHistFeeders returned error: %v", err)
	}
}

func TestRunHistFeedersWithRuntimeDepsRejectsNilDeps(t *testing.T) {
	err := RunHistFeeders(nil, func() []data.IHistFeeder { return nil }, make(chan int, 1), nil)
	if err == nil || !strings.Contains(err.Error(), "runtime dependencies") {
		t.Fatalf("nil runtime dependencies error = %v, want explicit dependency error", err)
	}
}

// barOrderTestDeps selects the replay ordering mode explicitly: backtests hash
// same-bar symbols with the configured seed, other modes keep symbol order.
func barOrderTestDeps(backtest bool, seed uint64) *data.RuntimeDeps {
	return &data.RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBy(backtest, false))), Config: config.NewSpecWithDirs(&config.Config{BTBarOrderSeed: seed}, "", "")},
	}
}

func replaySymbolOrder(t *testing.T, deps *data.RuntimeDeps, symbols []string, times []int64) []histFeederBatch {
	var runs []histFeederBatch
	feeders := make([]data.IHistFeeder, 0, len(symbols))
	for _, sym := range symbols {
		feeders = append(feeders, &stubHistFeeder{symbol: sym, times: times, runs: &runs})
	}
	if err := RunHistFeeders(deps, func() []data.IHistFeeder { return feeders }, make(chan int, 1), nil); err != nil {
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

// bt_bar_order: symbol (and the bt_compat preset) restore the ascending symbol order of the old engine in a
// backtest; an explicit bt_bar_order wins over the preset.
func TestRunHistFeedersBarOrderSymbolCompat(t *testing.T) {
	for name, cfg := range map[string]*config.Config{
		"bt_bar_order": {BTBarOrder: config.BtBarOrderSymbol},
		"bt_compat":    {BTCompat: config.BtCompatV09},
	} {
		deps := &data.RuntimeDeps{Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBy(true, false))), Config: config.NewSpecWithDirs(cfg, "", "")}}
		var symbols []string
		for i := 23; i >= 0; i-- {
			symbols = append(symbols, fmt.Sprintf("S%02d/USDT", i))
		}
		runs := replaySymbolOrder(t, deps, symbols, []int64{100, 200, 300})
		for i, run := range runs {
			if want := fmt.Sprintf("S%02d/USDT", i%24); run.symbol != want {
				t.Fatalf("%s: run %d is %s, want %s", name, i, run.symbol, want)
			}
		}
	}
	hashDeps := barOrderTestDeps(true, 0)
	hashDeps.Config = config.NewSpecWithDirs(&config.Config{BTCompat: config.BtCompatV09, BTBarOrder: config.BtBarOrderHash}, "", "")
	runs := replaySymbolOrder(t, hashDeps, []string{"a", "b", "c", "d", "e", "f", "g", "h"}, []int64{100, 200, 300, 400})
	asc := true
	for i, run := range runs {
		asc = asc && run.symbol == string(rune('a'+i%8))
	}
	if asc {
		t.Fatal("explicit bt_bar_order: hash must override the bt_compat preset")
	}
}
