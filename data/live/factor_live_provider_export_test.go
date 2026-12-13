package live

import (
	"context"
	"fmt"
	"sync"

	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/pipeline"
	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/orm"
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
		through, warmErr = f.warmTfWithErr(tf, rows)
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
		p := &LiveProvider{catalog: deps.Catalog, Deps: deps, Symbols: deps.Symbols, FeederSet: data.FeederSet{holders: map[int32]data.IDataFeeder{}, deps: deps, wsSubs: deps.Strategies.WsJobs(deps.Symbols)}}
		p.generationFactory = factory
		p.newFeeder = func(symbol *orm.Instrument, tfs []string) (data.IDataFeeder, *errs.Error) {
			if symbol == nil {
				return nil, errs.NewMsg(1, "missing fixture symbol")
			}
			feeder := &data.SeriesFeeder{Feeder: data.Feeder{Instrument: symbol, deps: deps, symbols: deps.Symbols, tfBars: map[string][]*orm.DataSeries{}}}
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
	if _, exists := p.getHolder(row.Ins.ID); !exists {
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
	holder, found := p.getHolder(row.Ins.ID)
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
	holder, ok := p.getHolder(ins.ID)
	if !ok {
		return nil
	}
	for _, row := range holder.(*generationWarmupFeeder).tfBars[timeframe] {
		if row.TimeMS == timeMS {
			copyRow := *row
			return &copyRow
		}
	}
	return nil
}
