package live

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

// FactorLiveGenerationHarness supplies independent in-memory provider/feeder
// generations. It uses real callback admission, warming and Stop/Join. Only
// historical reads and the physical socket are fixture-owned.
type FactorLiveGenerationHarness struct {
	mu          sync.Mutex
	providers   []*LiveProvider
	History     func(int, *orm.Instrument, string, int) ([]*orm.DataSeries, error)
	WarmStarted func(int)
}

type generationWarmupFeeder struct {
	*data.SeriesFeeder
	harness *FactorLiveGenerationHarness
	index   int
}

func (f *generationWarmupFeeder) WarmTfs(_ int64, nums map[string]int, _ *cliui.PrgBar) (int64, map[string][2]int, *errs.Error) {
	if f.harness.WarmStarted != nil {
		f.harness.WarmStarted(f.index)
	}
	var through int64
	for tf, count := range nums {
		if count == 0 {
			continue
		}
		rows, err := f.harness.History(f.index, f.Instrument, tf, count)
		if err != nil {
			return 0, nil, errs.New(1, err)
		}
		var warmErr *errs.Error
		through, warmErr = f.WarmTfWithErr(tf, rows)
		if warmErr != nil {
			return 0, nil, warmErr
		}
	}
	return through, nil, nil
}

func NewFactorLiveGenerationHarness(deps *data.RuntimeDeps) (*FactorLiveGenerationHarness, *LiveProvider) {
	h := &FactorLiveGenerationHarness{}
	var factory LiveProviderGenerationFactory
	factory = func(_ context.Context, _ *source.SubscriptionPlan) (*LiveProvider, error) {
		h.mu.Lock()
		index := len(h.providers)
		p := &LiveProvider{catalog: deps.Catalog, Deps: deps, Symbols: deps.Symbols, FeederSet: data.FeederSet{Holders: map[int32]data.IDataFeeder{}, Deps: deps, WsSubs: deps.Strategies.WsJobs(deps.Symbols)}}
		p.generationFactory = factory
		p.NewFeeder = func(symbol *orm.Instrument, tfs []string) (data.IDataFeeder, *errs.Error) {
			if symbol == nil {
				return nil, errs.NewMsg(1, "missing fixture symbol")
			}
			feeder := &data.SeriesFeeder{Feeder: data.Feeder{Instrument: symbol, Deps: deps, Symbols: deps.Symbols, TfBars: map[string][]*orm.DataSeries{}}}
			for _, tf := range tfs {
				seconds, _ := utils2.TFToSecSafe(tf)
				feeder.States = append(feeder.States, &pipeline.BarAssembler{TimeFrame: tf, TFSecs: seconds})
			}
			return &generationWarmupFeeder{SeriesFeeder: feeder, harness: h, index: index}, nil
		}
		h.providers = append(h.providers, p)
		h.mu.Unlock()
		return p, nil
	}
	initial, _ := factory(context.Background(), nil)
	return h, initial
}

func (h *FactorLiveGenerationHarness) Emit(index int, row *orm.DataSeries) error {
	h.mu.Lock()
	p := h.providers[index]
	h.mu.Unlock()
	if h.Stopped(index) {
		return context.Canceled
	}
	if _, exists := p.GetHolder(row.Ins.ID); !exists {
		return fmt.Errorf("fixture generation lacks holder")
	}
	seconds, _ := utils2.TFToSecSafe(row.TimeFrame)
	MakeOnSeriesMsg(p)(&spider.SeriesMsg{Sid: row.Ins.ID, NotifySeries: spider.NotifySeries{TFSecs: seconds, Interval: seconds, Rows: []*orm.DataSeries{row}}})
	p.joinHandlers()
	if p.subscriptionSink != nil {
		p.subscriptionSink.mu.Lock()
		defer p.subscriptionSink.mu.Unlock()
		return p.subscriptionSink.firstErr
	}
	return nil
}

func (h *FactorLiveGenerationHarness) Stopped(index int) bool {
	h.mu.Lock()
	p := h.providers[index]
	h.mu.Unlock()
	p.handlerLock.Lock()
	defer p.handlerLock.Unlock()
	return p.handlerStop
}

// EndEnvironment drives the callback installed on the actual managed feeder.
func (h *FactorLiveGenerationHarness) EndEnvironment(index int, row *orm.DataSeries) error {
	h.mu.Lock()
	p := h.providers[index]
	h.mu.Unlock()
	if h.Stopped(index) {
		return context.Canceled
	}
	holder, found := p.GetHolder(row.Ins.ID)
	if !found {
		return fmt.Errorf("fixture generation lacks holder")
	}
	holder.(*generationWarmupFeeder).OnEnvEnd(row)
	p.subscriptionSink.mu.Lock()
	defer p.subscriptionSink.mu.Unlock()
	return p.subscriptionSink.firstErr
}

func (h *FactorLiveGenerationHarness) Cached(index int, pair, timeframe string, timeMS int64) *orm.DataSeries {
	h.mu.Lock()
	p := h.providers[index]
	h.mu.Unlock()
	ins, lookupErr := p.Symbols.Lookup(pair)
	if lookupErr != nil {
		return nil
	}
	holder, ok := p.GetHolder(ins.ID)
	if !ok {
		return nil
	}
	for _, row := range holder.(*generationWarmupFeeder).TfBars[timeframe] {
		if row.TimeMS == timeMS {
			copyRow := *row
			return &copyRow
		}
	}
	return nil
}

// FactorLiveProviderFixture installs in-memory, already-subscribed feeders only
// in test builds. Delivery uses the real provider handler and SeriesFeeder.
// Historical warming/storage and spider sockets are outside this fixture.
func FactorLiveProviderFixture(t *testing.T, deps *data.RuntimeDeps, symbols []*orm.Instrument, consume data.FnDataSeries) (*LiveProvider, func(*spider.SeriesMsg)) {
	t.Helper()
	p := &LiveProvider{FeederSet: data.FeederSet{Holders: map[int32]data.IDataFeeder{}}, Deps: deps, Symbols: deps.Symbols}
	for _, symbol := range symbols {
		p.SetHolder(symbol.ID, &data.SeriesFeeder{Feeder: data.Feeder{Instrument: symbol, Deps: deps, Symbols: deps.Symbols, CallBack: consume, TfBars: map[string][]*orm.DataSeries{}, States: []*pipeline.BarAssembler{{TimeFrame: "1m", TFSecs: 60}, {TimeFrame: "1h", TFSecs: 3600}}}})
	}
	onMessage := MakeOnSeriesMsg(p)
	t.Cleanup(func() { _ = p.Stop(); p.Join() })
	return p, func(msg *spider.SeriesMsg) {
		onMessage(msg)
		// Wait before the next message advances the injected receipt clock.
		p.joinHandlers()
	}
}

type factorWarmupFeeder struct {
	*data.SeriesFeeder
	rows []*orm.DataSeries
}

func (f *factorWarmupFeeder) WarmTfs(_ int64, tfNums map[string]int, _ *cliui.PrgBar) (int64, map[string][2]int, *errs.Error) {
	var end int64
	for tf := range tfNums {
		var err *errs.Error
		end, err = f.WarmTfWithErr(tf, f.rows)
		if err != nil {
			return 0, nil, err
		}
	}
	return end, nil, nil
}

// FactorLiveWarmupFixture runs the real SubWarmPairs orchestration and the
// actual SeriesFeeder warmup callbacks. Only historical storage fetches and
// spider network subscription are replaced by already-loaded typed rows.
func FactorLiveWarmupFixture(t *testing.T, deps *data.RuntimeDeps, symbols []*orm.Instrument, history map[int32][]*orm.DataSeries, consume data.FnDataSeries) *data.FeederSet {
	t.Helper()
	p := &data.FeederSet{Deps: deps, Holders: make(map[int32]data.IDataFeeder), WsSubs: deps.Strategies.WsJobs(deps.Symbols)}
	p.NewFeeder = func(symbol *orm.Instrument, tfs []string) (data.IDataFeeder, *errs.Error) {
		feeder := &data.SeriesFeeder{Feeder: data.Feeder{Instrument: symbol, Deps: deps, Symbols: deps.Symbols, CallBack: consume, TfBars: make(map[string][]*orm.DataSeries)}}
		feeder.SubTfs(tfs, false)
		return &factorWarmupFeeder{SeriesFeeder: feeder, rows: history[symbol.ID]}, nil
	}
	return p
}
