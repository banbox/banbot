package replay

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

type stubSeriesSource struct {
	info           *orm.SeriesInfo
	version        string
	fetchCount     int
	subscribeCount int
	rows           []*orm.DataRecord
	subscribedSubs [][]*series.DataSub
	subscribeErr   error
	fetchErr       error
}

func newStubRegistrySource(name string) *stubSeriesSource {
	return &stubSeriesSource{
		info: &orm.SeriesInfo{
			Name:      name,
			TimeFrame: "1d",
			Binding: orm.SeriesBinding{
				Table:      name,
				TimeColumn: "ts",
				EndColumn:  "end_ms",
				SIDColumn:  "sid",
				Fields: []orm.SeriesField{
					{Name: "value", Type: "float", Role: "value"},
				},
			},
		},
	}
}

// resetDataSourcesForTest empties the static definition table for the test and
// returns a fresh runtime catalog.
func resetDataSourcesForTest(t *testing.T) *source.DataSourceCatalog {
	t.Helper()
	source.SourceDefinitions.mu.Lock()
	old := source.SourceDefinitions.factories
	source.SourceDefinitions.factories = make(map[string]source.DataSourceFactory)
	source.SourceDefinitions.mu.Unlock()
	t.Cleanup(func() {
		source.SourceDefinitions.mu.Lock()
		source.SourceDefinitions.factories = old
		source.SourceDefinitions.mu.Unlock()
	})
	return source.NewDataSourceCatalog()
}

func (s *stubSeriesSource) Info() *orm.SeriesInfo {
	return s.info
}

func (s *stubSeriesSource) Version() string {
	return s.version
}

func (s *stubSeriesSource) FetchHistory(ctx context.Context, sub *series.DataSub, startMS, endMS int64) ([]*orm.DataRecord, error) {
	s.fetchCount++
	if s.fetchErr != nil {
		return nil, s.fetchErr
	}
	return append([]*orm.DataRecord(nil), s.rows...), nil
}

func (s *stubSeriesSource) SubscribeLive(ctx context.Context, subs []*series.DataSub, sink source.DataSink) error {
	s.subscribeCount++
	cp := make([]*series.DataSub, 0, len(subs))
	for _, sub := range subs {
		if sub == nil {
			cp = append(cp, nil)
			continue
		}
		dup := *sub
		cp = append(cp, &dup)
	}
	s.subscribedSubs = append(s.subscribedSubs, cp)
	return s.subscribeErr
}

type stubDataSink struct{}

type stubSeriesRepo struct {
	ensureTableCalls int
	insertCalls      int
	deleteCalls      int
	updateCalls      int
	missingCalls     int
	queryRows        []*orm.DataRecord
	missing          []orm.MSRange
	coverage         map[string][]orm.MSRange
	coverageRows     []*orm.DataRecord
	coverageStart    int64
	coverageEnd      int64
	ensureTableErr   *errs.Error
	insertErr        *errs.Error
	queryErr         *errs.Error
	deleteErr        *errs.Error
	updateErr        *errs.Error
}

func (s *stubSeriesRepo) EnsureSeriesTable(ctx context.Context, info *orm.SeriesInfo) *errs.Error {
	s.ensureTableCalls++
	return s.ensureTableErr
}

func (s *stubSeriesRepo) InsertSeriesBatch(ctx context.Context, info *orm.SeriesInfo, rows []*orm.DataRecord) *errs.Error {
	s.insertCalls++
	return s.insertErr
}

func (s *stubSeriesRepo) QuerySeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, limit int) ([]*orm.DataRecord, *errs.Error) {
	if s.queryErr != nil {
		return nil, s.queryErr
	}
	var out []*orm.DataRecord
	for _, row := range s.queryRows {
		if row == nil || row.TimeMS < startMS || row.TimeMS >= endMS {
			continue
		}
		out = append(out, row)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (s *stubSeriesRepo) DeleteSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	s.deleteCalls++
	return s.deleteErr
}

func (s *stubSeriesRepo) MissingSeriesRanges(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) ([]orm.MSRange, *errs.Error) {
	s.missingCalls++
	if s.queryErr != nil {
		return nil, s.queryErr
	}
	if s.missing != nil {
		return append([]orm.MSRange(nil), s.missing...), nil
	}
	missing := []orm.MSRange{{Start: startMS, Stop: endMS}}
	for _, covered := range s.coverage[fmt.Sprintf("%s:%d", info.Name, sid)] {
		var remaining []orm.MSRange
		for _, item := range missing {
			if covered.Stop <= item.Start || covered.Start >= item.Stop {
				remaining = append(remaining, item)
				continue
			}
			if item.Start < covered.Start {
				remaining = append(remaining, orm.MSRange{Start: item.Start, Stop: covered.Start})
			}
			if covered.Stop < item.Stop {
				remaining = append(remaining, orm.MSRange{Start: covered.Stop, Stop: item.Stop})
			}
		}
		missing = remaining
	}
	return missing, nil
}

func (s *stubSeriesRepo) UpdateSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	s.updateCalls++
	return s.updateErr
}

func (s *stubSeriesRepo) UpdateSeriesCoverage(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, rows []*orm.DataRecord) *errs.Error {
	s.updateCalls++
	s.coverageStart = startMS
	s.coverageEnd = endMS
	s.coverageRows = append([]*orm.DataRecord(nil), rows...)
	if s.updateErr == nil {
		if s.coverage == nil {
			s.coverage = make(map[string][]orm.MSRange)
		}
		key := fmt.Sprintf("%s:%d", info.Name, sid)
		s.coverage[key] = append(s.coverage[key], orm.MSRange{Start: startMS, Stop: endMS})
	}
	return s.updateErr
}

func (s *stubSeriesRepo) GetSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32) (int64, int64, *errs.Error) {
	return 0, 0, nil
}

func (s stubDataSink) Emit(sub *series.DataSub, rows []*orm.DataRecord) error {
	return nil
}

func TestDataSourceCatalogIsolatesRuntimeLookupActivationAndHistory(t *testing.T) {
	catalog := resetDataSourcesForTest(t)
	const sourceName = "macro_catalog_isolation_test"
	const sid int32 = 707
	newSource := func(field string) *stubSeriesSource {
		src := newStubRegistrySource(sourceName)
		src.info.Binding.Fields = []orm.SeriesField{{Name: field, Type: "float", Role: "value"}}
		return src
	}
	catalogA := source.NewDataSourceCatalog()
	catalogB := source.NewDataSourceCatalog()
	sourceA := newSource("runtime_a")
	sourceB := newSource("runtime_b")
	if err := catalogA.RegisterDataSource(sourceA); err != nil {
		t.Fatalf("register catalog A source: %v", err)
	}
	if err := catalogB.RegisterDataSource(sourceB); err != nil {
		t.Fatalf("register catalog B source: %v", err)
	}
	global := newSource("legacy_global")
	if err := catalog.RegisterDataSource(global); err != nil {
		t.Fatalf("register legacy source: %v", err)
	}

	job := func(field string) *strat.StratJob {
		exs := &orm.Instrument{ID: sid, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
		return &strat.StratJob{
			Ins: exs,
			Strat: &strat.TradeStrat{
				Handlers: strat.Handlers{
					OnDataSubs: func(*strat.StratJob) []*series.DataSub {
						return []*series.DataSub{{Source: sourceName, Ins: exs, TimeFrame: "1d", Fields: []string{field}}}
					},
				},
			},
		}
	}

	runtimeA := source.NewSeriesRuntimeWithCatalog(catalogA, stubDataSink{})
	runtimeB := source.NewSeriesRuntimeWithCatalog(catalogB, stubDataSink{})
	runtimeA.Repo = &stubSeriesRepo{}
	runtimeB.Repo = &stubSeriesRepo{}
	planA, err := runtimeA.Plan(strat.DataJobs([]*strat.StratJob{job("runtime_a")}), 100, 200)
	if err != nil {
		t.Fatalf("plan catalog A: %v", err)
	}
	planB, err := runtimeB.Plan(strat.DataJobs([]*strat.StratJob{job("runtime_b")}), 100, 200)
	if err != nil {
		t.Fatalf("plan catalog B: %v", err)
	}
	if len(planA.Subs) != 1 || !slices.Contains(planA.Subs[0].Fields, "runtime_a") || slices.Contains(planA.Subs[0].Fields, "runtime_b") {
		t.Fatalf("catalog A planned fields leaked: %+v", planA.Subs)
	}
	if len(planB.Subs) != 1 || !slices.Contains(planB.Subs[0].Fields, "runtime_b") || slices.Contains(planB.Subs[0].Fields, "runtime_a") {
		t.Fatalf("catalog B planned fields leaked: %+v", planB.Subs)
	}
	if err := runtimeA.Ensure(context.Background(), planA); err != nil {
		t.Fatalf("ensure catalog A: %v", err)
	}
	if err := runtimeB.Ensure(context.Background(), planB); err != nil {
		t.Fatalf("ensure catalog B: %v", err)
	}
	if sourceA.fetchCount != 1 || sourceB.fetchCount != 1 || global.fetchCount != 0 {
		t.Fatalf("history lookup crossed catalogs: fetch A=%d B=%d global=%d", sourceA.fetchCount, sourceB.fetchCount, global.fetchCount)
	}
	if err := runtimeA.ActivateNew(context.Background(), planA.Subs); err != nil {
		t.Fatalf("activate catalog A: %v", err)
	}
	if err := runtimeB.ActivateNew(context.Background(), planB.Subs); err != nil {
		t.Fatalf("activate catalog B: %v", err)
	}
	if sourceA.subscribeCount != 1 || sourceB.subscribeCount != 1 || global.subscribeCount != 0 {
		t.Fatalf("activation crossed catalogs: subscribe A=%d B=%d global=%d", sourceA.subscribeCount, sourceB.subscribeCount, global.subscribeCount)
	}

	clockA := btime.NewClockState(true, nil)
	clockA.SetTimeMS(100)
	configSnapshot := config.NewSnapshot(&config.Config{TimeRange: &config.TimeTuple{StartMS: 100, EndMS: 200}})
	providerA, providerErr := NewHistProvider(&data.RuntimeDeps{
		Env: &rtenv.Env{Clock: clockA, Config: configSnapshot},

		Catalog: catalogA, Strategies: strat.NewState(),
	}, nil, nil, nil, false, nil)
	if providerErr != nil {
		t.Fatal(providerErr)
	}
	providerA.seriesRepo = &stubSeriesRepo{}
	if err := providerA.SetSeriesSubs(planA.Subs); err != nil {
		t.Fatalf("historical provider catalog A: %v", err)
	}
	feeder := providerA.series[series.DataSubKey(sourceName, sid, "1d")]
	if feeder == nil {
		t.Fatalf("provider A did not create a series feeder")
	}
	projectedFields := make([]string, 0, len(feeder.info.Binding.Fields))
	for _, field := range feeder.info.Binding.Fields {
		projectedFields = append(projectedFields, field.Name)
	}
	if !slices.Contains(projectedFields, "runtime_a") || slices.Contains(projectedFields, "runtime_b") {
		t.Fatalf("provider A projected fields=%v", projectedFields)
	}

	noCatalogRuntime := source.NewSeriesRuntimeWithCatalog(nil, stubDataSink{})
	if err := noCatalogRuntime.ActivateNew(context.Background(), planA.Subs); err == nil {
		t.Fatalf("explicit runtime without catalog unexpectedly used legacy source")
	}
	if global.subscribeCount != 0 {
		t.Fatalf("explicit runtime without catalog subscribed through legacy catalog: %d", global.subscribeCount)
	}
}
